#!/usr/bin/env python


#  from argparse import ArgumentParser
import logging
import os
import sys
from argparse import ArgumentDefaultsHelpFormatter, ArgumentParser, Namespace
from datetime import date as dtd
from datetime import datetime
from getpass import getpass
from pprint import pprint
from re import search
from sys import exit, stderr
from uuid import UUID, uuid5

from cerberus import Validator
from fints.client import FinTS3PinTanClient
from yaml import dump, safe_load
from yaml.scanner import ScannerError
from zenmoney import (
    Diff,
    OAuth2,
    Request,
    Transaction,
    ZenMoneyException,
    ZenObjectsList,
    timestamp,
)

"""
First connection:
    * Get credentials for bank fin-ts (HBCI) and account info
"""

log = logging.getLogger("fints2zen")

# Never change it: the transaction IDs in ZenMoney are derived from it
ID_NAMESPACE = UUID("8096b78f-345d-4667-89da-289ecd66e14c")
# Like 409 Conflict: some bank transactions look like existing ones
EXIT_HELD = 49
HOLD_WINDOW_DAYS = 7


def is_deterministic(tr_id: str) -> bool:
    try:
        return UUID(tr_id).version == 5
    except ValueError:
        return False


class InterTransaction(tuple):
    """
    Helping class to sorting transactions by first element
    """

    def __lt__(self, other):
        return self[0] < other[0]


class InterTransactions(list):
    """
    Intermidiate class to compare transaction from zenmoney and fints
    """

    def keys(self):
        return [i[0] for i in self]

    def compare_to(self, bank: "InterTransactions", deleted_ids: set) -> tuple:
        """
        self is zenmoney, returns (only_zen, both, upload, held)
        held is a list of (bank_transaction, [nearby zen transactions])
        """
        known_ids = {z[1]["id"] for z in self} | deleted_ids
        both = [b for b in bank if b[1]["id"] in known_ids]
        matched_ids = {b[1]["id"] for b in both}
        zen_rest = [z for z in self if z[1]["id"] not in matched_ids]
        # Transactions uploaded before the deterministic IDs
        legacy = [z for z in zen_rest if not is_deterministic(z[1]["id"])]

        only_bank = []
        for b in bank:
            if b[1]["id"] in known_ids:
                continue
            index = next((i for i, z in enumerate(legacy) if z[0] == b[0]), None)
            if index is None:
                only_bank.append(b)
                continue
            both.append(b)
            del legacy[index]

        upload, held = [], []
        for b in only_bank:
            b_date = dtd.fromisoformat(b[0][0])
            near = [
                z
                for z in legacy
                if z[0][1:] == b[0][1:]
                and abs((dtd.fromisoformat(z[0][0]) - b_date).days) <= HOLD_WINDOW_DAYS
            ]
            if near:
                held.append((b, near))
            else:
                upload.append(b)

        only_zen = legacy + [z for z in zen_rest if is_deterministic(z[1]["id"])]
        only_zen.sort()
        both.sort()
        upload.sort()
        return (
            InterTransactions(only_zen),
            InterTransactions(both),
            InterTransactions(upload),
            held,
        )


class FinTs(object):
    """
    Class for data from FinTS banking API
    """

    # TODO: a DatePattern NamedTuple (regex, fmt, example) with a test over
    # all examples would turn the comments below into checked data
    date_patterns = (
        # Card payments, the amount may follow: KAUFUMSATZ19.05 381.20013504ARN
        (r"KAUFUMSATZ\d\d\.\d\d", "KAUFUMSATZ%d.%m"),
        (r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d", "%Y-%m-%dT%H:%M:%S"),  # 2019-02-12T17:05:47
        (r"\d{4}\.\d\d\.\d\dT\d\d\.\d\d\.\d\d", "%Y.%m.%dT%H.%M.%S"),
        (r"\d\d\.\d\d \d{6}", "%d.%m %H%M%S"),  # 14.02 163532 : 14.02163532ARN
        (r"\d\d\.\d\d \d\d\.\d\d", "%d.%m %H.%M"),  # 12.02 09.56
        # 08.01 09:00 : 08.0109.00
        (r" \d\d\.\d\d \d\d:\d\d ", " %d.%m %H:%M "),
        (r" \d\d\.\d{4}\.\d\d ", " %d.%m%H.%M "),  # 08.0109.00
        (r"\d\d\.\d\d\.\d{4}", "%d.%m.%Y"),  # 01.02.2019
        (r"\d\d\.\d\d ", "%d.%m "),  # '14.02 '
        (r"\d\d\.\d{8}ARN", "%d.%m%H%M%SARN"),  # 21.02164412ARN
    )

    transaction_types = (  # Type by posting_text
        ("Entgelt", "Fee"),
        ("Gehalt/Rente", "Salary/Pension"),
        ("Abbuchung", "Debit entry"),
        ("Gutschrift", "Credit/Top up"),
        ("Überweisung", "Transfer"),
    )

    def __init__(self, blz: str, username: str, pin: str, url: str, *args, **kwargs):
        _fints = FinTS3PinTanClient(
            str(blz),
            str(username),
            str(pin),
            str(url),
            *args,
            product_id="9FA6681DEC0CF3046BFC2F8A6",
            **kwargs,
        )
        self.accounts = _fints.get_sepa_accounts()
        self.balance = {}
        self.transactions = {}
        for a in self.accounts:
            self.balance[a.iban] = _fints.get_balance(a)
            self.transactions[a.iban] = _fints.get_transactions(a)

    @staticmethod
    def _get_date(string: str, booking_date: dtd) -> str:
        """
        Returns the payment date found in the transaction purpose,
        or the booking date if there is none.
        Dates without a year get it from the booking date.
        """
        # Never strptime without %Y: Python 3.15 changes that behavior.
        # 2000 is a leap year, so 29.02 passes; the real year is set later.
        dummy_year = 2000

        def parse(date_str: str, date_fmt: str) -> tuple:
            if "%Y" in date_fmt:
                return datetime.strptime(date_str, date_fmt).date(), True
            try:
                date = datetime.strptime(
                    f"{date_str} {dummy_year}", f"{date_fmt} %Y"
                ).date()
            except ValueError:
                if not date_fmt.endswith("ARN"):
                    raise
                # Bools-t like 08.12360904ARN has a broken time part
                date = datetime.strptime(
                    f"{date_str[:5]} {dummy_year}", "%d.%m %Y"
                ).date()
            return date, False

        matched = False
        for pattern, fmt in FinTs.date_patterns:
            s = search(pattern, string)
            if not s:
                continue
            matched = True
            try:
                date, has_year = parse(s[0], fmt)
            except ValueError:
                continue
            if has_year:
                return str(date)
            year = booking_date.year
            if booking_date.month == 1 and date.month == 12:
                year -= 1
            try:
                return str(date.replace(year=year))
            except ValueError:
                # 29.02 in a non-leap year
                continue

        if matched:
            log.warning(
                "Failed to parse the payment date, using the booking date %s: %r",
                booking_date,
                string,
            )
        return str(booking_date)

    def get_transactions(
        self, iban: str, account_uuid: str, transfer_uuid: str
    ) -> InterTransactions:
        """
        iban: the IBAN number in account
        account_uuid: account ID in zenmoney for the IBAN
        transfer_uuid: zenmoney account UUID for default withdraw
        """
        transactions = InterTransactions()
        occurrences = {}  # type: dict
        for tr in self.transactions[iban]:
            tr = tr.data
            date = self._get_date(str(tr["purpose"]), tr["date"])
            amount = float(tr["amount"].amount)

            # payee could be None
            payee = tr["applicant_name"] or ""
            if 0 < amount:
                income_amount = amount
                outcome_amount = 0.0
                income_account = account_uuid
                outcome_account = account_uuid
            elif amount < 0:
                income_amount = 0.0
                outcome_amount = -amount
                outcome_account = account_uuid
                # IngDiba related
                if payee.startswith("Bargeldauszahlung "):
                    # If payee starts with the word, this is a withdraw
                    payee = payee[18:]
                    income_account = transfer_uuid
                    income_amount = outcome_amount
                else:
                    income_account = account_uuid
            else:
                # ignore service messages with amount == 0
                continue

            # IngDiba related
            if payee.startswith("VISA "):
                payee = payee[5:]

            currency = tr["currency"]

            # Only structured fields: purpose and applicant_iban differ between
            # mt-940 4.x and 5.x
            id_fields = (
                iban,
                tr["date"].isoformat(),
                f"{tr['amount'].amount:.2f}",
                currency,
            )
            n = occurrences.get(id_fields, 0)
            occurrences[id_fields] = n + 1
            tr_id = str(uuid5(ID_NAMESPACE, "|".join(id_fields + (str(n),))))

            comment = tr["purpose"]
            transactions.append(
                InterTransaction(
                    (
                        (date, amount, currency),
                        {
                            "date": date,
                            "income": income_amount,
                            "incomeAccount": income_account,
                            "incomeInstrument": 3,
                            "outcome": outcome_amount,
                            "outcomeAccount": outcome_account,
                            "outcomeInstrument": 3,
                            "originalPayee": payee.strip(),
                            "payee": payee.strip(),
                            "comment": comment,
                            "id": tr_id,
                            # '__raw': tr,
                        },
                    )
                )
            )
        return transactions


class Zen(object):
    """
    Class for data from ZenMoney API
    """

    def __init__(self, token: str, serverTimestamp: int):
        self.api = Request(token)
        self.diff = self.api.diff(
            Diff(
                serverTimestamp=serverTimestamp,
                forceFetch=[
                    "instrument",
                    "user",
                ],
            )
        )

    def get_transactions(self, account_uuid: str):
        def get_amount(tr: Transaction):
            if tr.incomeAccount == tr.outcomeAccount == account_uuid:
                # Normal transaction
                amount = max(tr.income, tr.outcome)
                if 0 < tr.outcome:
                    amount = -amount
                return amount, "income"
            elif tr.incomeAccount == account_uuid:
                return tr.income, "income"
            elif tr.outcomeAccount == account_uuid:
                return -tr.outcome, "outcome"
            else:
                raise Exception("Something is definitely broken")

        transactions = InterTransactions()
        for tr in self.diff.transaction.by_account(account_uuid):
            if tr.deleted:
                continue
            amount, tr_type = get_amount(tr)

            tr_currency_id = getattr(tr, tr_type + "Instrument")
            currency = self.diff.instrument.by_id(tr_currency_id).shortTitle
            transactions.append(
                InterTransaction(
                    (
                        (str(tr.date), amount, currency),
                        {
                            "date": tr.date,
                            "income": tr.income,
                            "incomeAccount": tr.incomeAccount,
                            "incomeInstrument": tr.incomeInstrument,
                            "outcome": tr.outcome,
                            "outcomeAccount": tr.outcomeAccount,
                            "outcomeInstrument": tr.outcomeInstrument,
                            "originalPayee": tr.originalPayee,
                            "comment": tr.comment,
                            "id": tr.id,
                        },
                    )
                )
            )

        return transactions

    def deleted_ids(self, account_uuid: str) -> set:
        return {
            tr.id
            for tr in self.diff.transaction.by_account(account_uuid)
            if tr.deleted
        }


v = Validator(
    {
        "bank": {
            "type": "dict",
            "required": True,
            "schema": {
                "blz": {"required": True, "type": "string"},
                "username": {
                    "required": True,
                    "anyof_type": ["string", "integer"],
                },
                "pin": {"required": True, "type": "string"},
                "url": {"required": True, "type": "string"},
            },
        },
        "zenmoney": {
            "required": True,
            "type": "dict",
            "schema": {
                "token": {"required": True, "type": "string"},
                "withdraw_account": {"required": True, "type": "string"},
            },
        },
        "accounts": {
            "required": True,
            "type": "list",
            "schema": {
                "type": "list",
                "minlength": 2,
                "maxlength": 2,
                "schema": {
                    "type": "string",
                    "regex": "^[-a-zA-Z0-9]+$",
                },
            },
            "minlength": 1,
        },
    }
)


def get_config(filename: str) -> dict:
    """
    Function to get or fill the config with the user interactive values

    Keyword argument:
    filename -- string with filename to read or write
    """
    try:
        with open(filename) as c:
            config = safe_load(c)
    except FileNotFoundError:
        return write_config(filename)
    except ScannerError:
        stderr.write("Fail to read yaml config fom file {}".format(filename))
        raise
    is_valid = v.validate(config)
    if not is_valid:
        stderr.write("Fail to validate the config: {}".format(v.errors))
        exit(1)
    return config


def write_config(filename: str) -> dict:
    """
    Fill the config with user input
    """
    config = {"bank": {}, "zenmoney": {}, "accounts": []}  # type: dict
    print("Filling up the config from the input.\nPlease, enter your bank credentials")
    config["bank"]["blz"] = int(input("  Please, enter blz (int): "))
    config["bank"]["username"] = str(input("  Please, enter username: "))
    config["bank"]["pin"] = getpass("  Please, enter pin: ")
    config["bank"]["url"] = str(input("  Please, enter url: "))
    print("Checking finTS credentials")
    bank = FinTs(
        config["bank"]["blz"],
        config["bank"]["username"],
        config["bank"]["pin"],
        config["bank"]["url"],
    )
    ibans = [a.iban for a in bank.accounts]

    print("Do you have a zenmoney oauth2 token?")
    if bool(int(input("1=Yes, 0=No [_1_/0]: ") or 1)):
        config["zenmoney"]["token"] = getpass("  Please, enter token: ")
    else:
        print(
            "You should register your application for zenmoney API,"
            "visit the page http://api.zenmoney.ru/consumer.html\n\n"
            "Please, enter necessary information to generate user token"
        )
        key = getpass("  Please, enter consumer_key: ")
        secret = getpass("  Please, enter consumer_secret: ")
        username = getpass("  Please, enter zenmoney username: ")
        password = getpass("  Please, enter zenmoney password: ")
        oauth = OAuth2(key, secret, username, password)
        config["zenmoney"]["token"] = oauth.token

    print("Checking ZenMoney credentials")
    zen = Zen(config["zenmoney"]["token"], 1)
    a_titles = [a.title for a in zen.diff.account]
    a_ids = [a.id for a in zen.diff.account]

    print("Next IBANs are available:\n  {}".format("\n  ".join(ibans)))
    print(
        "Next ZenMoney accounts are available:\n{}".format(
            "\n".join(["  {}: {}".format(a[0], a[1]) for a in zip(a_titles, a_ids)])
        )
    )

    config["zenmoney"]["withdraw_account"] = str(
        input("Enter the zenmoney account UUID for default withdraw transactions: ")
    )

    print('Enter space separated pairs of "IBAN" "zenmoney_UUID" to sync')
    while True:
        pair = [str(x) for x in input("empty line to stop: ").split(maxsplit=1)]
        if not pair:
            break

        if pair[0] not in ibans:
            print("{} not belongs to {}\nTry again".format(pair[0], ibans))
            continue
        if pair[1] not in a_ids:
            print("{} not belongs to {}\nTry again".format(pair[1], a_ids))
            continue
        config["accounts"].append(pair)

    is_valid = v.validate(config)
    if not is_valid:
        stderr.write("Fail to validate the config: {}".format(v.errors))
        exit(1)

    with open(filename, "w") as c:
        c.write(dump(config))
        print("Configuration is successfully written to {}".format(c.name))

    return config


def parse_args() -> Namespace:
    default_config = os.path.join(
        os.environ.get("APPDATA")
        or os.environ.get("XDG_CONFIG_HOME")
        or os.path.join(os.path.expandvars("$HOME"), ".config"),
        "fints2zen.yaml",
    )
    parser = ArgumentParser(formatter_class=ArgumentDefaultsHelpFormatter)
    parser.add_argument(
        "-c",
        "--config",
        default=default_config,
        type=str,
        help="application config, will be filled if file does not exist",
    )
    parser.add_argument(
        "-m",
        "--mode",
        default="bulk",
        choices=["bulk", "serial", "dry-run", "dump-ids"],
        help='"bulk" - send all transactions without approval,'
        ' "serial" - approve each transaction,'
        ' "dry-run" - only prints transactions to sync,'
        ' "dump-ids" - prints bank transaction IDs to compare hosts.'
        f" Exits with {EXIT_HELD} if transactions looking like existing"
        " ones were held back",
    )
    return parser.parse_args()


def bulk_send(zen: Zen, transactions: list) -> None:
    diff = Diff(serverTimestamp=timestamp(), transaction=transactions)
    zen.api.diff(diff)


def serial_send(zen: Zen, transactions: list, held: dict) -> int:
    """
    held maps transaction ID to the nearby zenmoney transactions
    Returns the amount of declined held transactions
    """
    declined_held = 0
    for tr in transactions:
        pprint(tr)
        near = held.get(tr["id"])
        if near:
            print("HELD, looks like:")
            for z in near:
                pprint(z[1])
        if bool(int(input("1=Yes, 0=No [_1_/0]: ") or 1)):
            diff = Diff(serverTimestamp=timestamp(), transaction=[tr])
            zen.api.diff(diff)
        elif near:
            declined_held += 1
    return declined_held


def log_held(b: InterTransaction, near: list) -> None:
    tr = b[1]
    log.warning(
        "Held %s %s %s %r %r, looks like %s",
        b[0][0],
        b[0][1],
        b[0][2],
        tr["payee"],
        tr["comment"],
        ", ".join(f"{z[1]['id']} on {z[0][0]}" for z in near),
    )


def main():
    logging.basicConfig(format="%(levelname)s: %(message)s")
    log.setLevel(logging.INFO)
    # stdout and stderr share the log file in the systemd unit, keep the order
    sys.stdout.reconfigure(line_buffering=True)  # type: ignore[union-attr]
    args = parse_args()
    config = get_config(args.config)
    bank = FinTs(
        config["bank"]["blz"],
        config["bank"]["username"],
        config["bank"]["pin"],
        config["bank"]["url"],
    )
    if args.mode == "dump-ids":
        for iban, account in config["accounts"]:
            for b in bank.get_transactions(
                iban, account, config["zenmoney"]["withdraw_account"]
            ):
                print(iban, *b[0], b[1]["id"])
        return

    server_timestamp = int(datetime.now().timestamp() - (3600 * 24 * 365 * 3))
    zen = Zen(config["zenmoney"]["token"], server_timestamp)
    held_left = 0
    for pair in range(len(config["accounts"])):
        z_transactions = zen.get_transactions(config["accounts"][pair][1])
        b_transactions = bank.get_transactions(
            config["accounts"][pair][0],
            config["accounts"][pair][1],
            config["zenmoney"]["withdraw_account"],
        )
        (only_zen, both, upload, held) = z_transactions.compare_to(
            b_transactions, zen.deleted_ids(config["accounts"][pair][1])
        )
        log.info(
            'Pair "%s to %s". Only in bank: %s, held: %s,'
            " only in zenmoney: %s, already synced: %s",
            config["accounts"][pair][0],
            config["accounts"][pair][1],
            len(upload),
            len(held),
            len(only_zen),
            len(both),
        )
        for b, near in held:
            log_held(b, near)

        to_send = list(upload)
        if args.mode == "serial":
            to_send += [b for b, _ in held]
        else:
            held_left += len(held)
        if not to_send:
            continue
        bank_to_zen = [Transaction(user=zen.diff.user[0].id, **i[1]) for i in to_send]
        try:
            suggest = zen.api.suggest(ZenObjectsList(bank_to_zen))
        except ZenMoneyException as e:
            print(e.response.__dict__)
            raise
        if sorted(s["id"] for s in suggest) != sorted(t.id for t in bank_to_zen):
            log.error("ZenMoney suggest changed the transaction IDs, nothing is sent")
            exit(1)

        if args.mode == "serial":
            held_left += serial_send(
                zen, suggest, {b[1]["id"]: near for b, near in held}
            )
            continue

        print("Transactions to sync: ")
        pprint(suggest)
        if args.mode == "bulk":
            bulk_send(zen, suggest)

    if held_left:
        log.warning(
            "%s transactions held back, check them with --mode serial", held_left
        )
        exit(EXIT_HELD)


if __name__ == "__main__":
    main()
