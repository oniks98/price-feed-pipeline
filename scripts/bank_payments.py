"""Create monobank and NovaPay payment import workbooks from invoice PDFs.

Run: python scripts/bank_payments.py
Use --bank monobank or --bank novapay to select one bank.
Use --dry-run to validate without creating files.
"""
from __future__ import annotations

import argparse
import re
import sys
import unicodedata
from collections import defaultdict
from copy import copy
from dataclasses import dataclass
from decimal import Decimal
from io import BytesIO
from pathlib import Path

from openpyxl import load_workbook
from pypdf import PdfReader


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INVOICE_DIR = PROJECT_ROOT / "data" / "invoice"


@dataclass(frozen=True)
class Payer:
    name: str
    iban: str
    tax_id: str


# Buyer details supplied by the user.
PAYERS = {
    "uri": Payer(
        "ФІЗИЧНА ОСОБА-ПІДПРИЄМЕЦЬ ШПУРИК ЮРІЙ ВАЛЕНТИНОВИЧ",
        "UA073220010000026005350021483",
        "2707316132",
    ),
    "emma": Payer(
        "ФІЗИЧНА ОСОБА-ПІДПРИЄМЕЦЬ ШПУРИК ЕММА ПИЛИПІВНА",
        "UA303220010000026009380099469",
        "2731507620",
    ),
}

BANK_HEADERS = {
    "monobank": (
        "№", "IBAN платника", "Сума", "Валюта (UAH/USD/EUR)",
        "IBAN отримувача", "Назва отримувача",
        "Ідентифікаційний код отримувача", "Призначення платежу",
    ),
    "novapay": (
        "Сума", "Валюта", "Призначення", "ЄДРПОУ/ІПН",
        "ЄДРПОУ/ІПН отримувача", "Назва отримувача",
        "IBAN платника", "IBAN отримувача",
    ),
}
HYPHENS = str.maketrans({"‐": "-", "‑": "-", "–": "-", "—": "-", "−": "-"})


@dataclass(frozen=True)
class Payment:
    source: Path
    payer: str
    amount: Decimal
    currency: str
    recipient_iban: str
    recipient_name: str
    recipient_code: str
    purpose: str
    invoice_number: str


def normalize(value: str) -> str:
    value = unicodedata.normalize("NFKC", value).translate(HYPHENS)
    return " ".join(value.split()).casefold()


def valid_iban(iban: str) -> bool:
    if not re.fullmatch(r"UA[0-9]{27}", iban):
        return False
    rearranged = iban[4:] + iban[:4]
    digits = "".join(str(ord(c) - 55) if c.isalpha() else c for c in rearranged)
    return int(digits) % 97 == 1


def one_match(pattern: str, text: str, field: str) -> re.Match[str]:
    matches = list(re.finditer(pattern, text, flags=re.IGNORECASE | re.MULTILINE))
    if len(matches) != 1:
        raise ValueError(f"{field}: ожидалось одно значение, найдено {len(matches)}")
    return matches[0]


def parse_invoice(path: Path) -> Payment:
    reader = PdfReader(path)
    text = "\n".join(page.extract_text() or "" for page in reader.pages)
    if not text.strip():
        raise ValueError("PDF не содержит извлекаемого текста; для скана нужен OCR")
    text = text.replace("\r\n", "\n").replace("\r", "\n").replace("\u00a0", " ").replace("\u202f", " ")

    title = one_match(
        r"^[ \t]*(Рахунок[ \t]+на[ \t]+оплату[ \t]*№[ \t]*(\S+)[ \t]+від[ \t]+[^\n]+?)[ \t]*$",
        text, "номер и дата счёта",
    )
    purpose = " ".join(title.group(1).split())
    invoice_number = title.group(2)
    supplier = one_match(r"^[ \t]*Постачальник[ \t]*:[ \t]*([^\n]+)", text, "поставщик")
    buyer = one_match(r"^[ \t]*Покупець[ \t]*:[ \t]*([^\n]+)", text, "покупатель")
    if supplier.start() >= buyer.start():
        raise ValueError("не удалось выделить раздел поставщика")
    supplier_section = text[supplier.end():buyer.start()]
    recipient_name = " ".join(supplier.group(1).split()).strip()
    buyer_name = normalize(buyer.group(1).strip().rstrip("\\").strip())
    payer = next((key for key, details in PAYERS.items() if normalize(details.name) == buyer_name), None)
    if payer is None:
        raise ValueError(f"неизвестный покупатель: {buyer.group(1).strip()}")
    if not valid_iban(PAYERS[payer].iban):
        raise ValueError("неверный IBAN платника в константах")

    account = one_match(
        r"^[ \t]*[ПP]/[рr][ \t]*:?[ \t]*(UA(?:[ \t]*[0-9]){27})(?![0-9])",
        supplier_section, "IBAN получателя",
    )
    recipient_iban = re.sub(r"\s+", "", account.group(1)).upper()
    if not valid_iban(recipient_iban):
        raise ValueError(f"неверная контрольная сумма IBAN получателя: {recipient_iban}")
    code = one_match(
        r"\bкод[ \t]+(?:за[ \t]+)?(?:ЄДРПОУ|ДРФО)[ \t]*[:№]?[ \t]*([0-9]{8}|[0-9]{10})(?![0-9])",
        supplier_section, "код получателя (ЄДРПОУ/ДРФО)",
    ).group(1)

    total = one_match(
        r"^[ \t]*Усього[ \t]+найменувань[ \t]+[0-9]+[ \t]*,?[ \t]*на[ \t]+суму[ \t]+"
        r"([0-9][0-9 ]*[,.][0-9]{2})[ \t]*(грн\.?|UAH|USD|EUR)(?=[ \t.]|$)",
        text, "итоговая сумма и валюта",
    )
    amount = Decimal(total.group(1).replace(" ", "").replace(",", "."))
    if amount <= 0:
        raise ValueError("сумма должна быть больше нуля")
    unit = total.group(2).casefold()
    currency = "UAH" if unit.startswith("грн") else unit.upper()
    return Payment(path, payer, amount, currency, recipient_iban, recipient_name, code, purpose, invoice_number)


def read_payments(directory: Path) -> list[Payment]:
    files = sorted((p for p in directory.iterdir() if p.is_file() and p.suffix.lower() == ".pdf"),
                   key=lambda p: p.name.casefold())
    if not files:
        raise ValueError(f"PDF не найдены: {directory}")
    payments: list[Payment] = []
    errors: list[str] = []
    seen: dict[tuple[str, str], Path] = {}
    for path in files:
        try:
            payment = parse_invoice(path)
            identity = (payment.recipient_code, normalize(payment.purpose))
            if identity in seen:
                raise ValueError(f"повтор номера и даты счёта у получателя; также {seen[identity].name}")
            seen[identity] = path
            payments.append(payment)
        except Exception as exc:
            errors.append(f"{path.name}: {exc}")
    if errors:
        raise ValueError("Ошибки в PDF. Файлы платежей не созданы.\n" + "\n".join(errors))
    return payments


def build_workbook(template: Path, payments: list[Payment], bank: str) -> bytes:
    if bank == "novapay" and any(p.currency != "UAH" for p in payments):
        raise ValueError("NovaPay: поддерживаются только счета в UAH")
    book = load_workbook(template)
    try:
        expected = tuple(normalize(h) for h in BANK_HEADERS[bank])
        matching = [
            sheet for sheet in book.worksheets
            if tuple(normalize(str(sheet.cell(1, i).value or "")) for i in range(1, 9)) == expected
        ]
        if len(matching) != 1:
            raise ValueError(f"{bank}: не найден единственный лист с ожидаемыми 8 столбцами")
        sheet = matching[0]
        if any(cell.value is not None for row in sheet.iter_rows(min_row=2, max_col=8) for cell in row):
            raise ValueError(f"{bank}: шаблон уже содержит платежи")

        styles = [copy(sheet.cell(2, col)._style) for col in range(1, 9)]
        for index, payment in enumerate(payments, start=1):
            payer = PAYERS[payment.payer]
            if bank == "monobank":
                values = (
                    index, payer.iban, float(payment.amount), payment.currency,
                    payment.recipient_iban, payment.recipient_name, payment.recipient_code, payment.purpose,
                )
            else:
                values = (
                    float(payment.amount), "UAH", payment.purpose, payer.tax_id,
                    payment.recipient_code, payment.recipient_name, payer.iban, payment.recipient_iban,
                )
            for col, value in enumerate(values, start=1):
                cell = sheet.cell(index + 1, col)
                cell._style = copy(styles[col - 1])
                cell.value = value
                if isinstance(value, str):
                    cell.data_type = "s"
                    cell.number_format = "@"
                elif (bank == "monobank" and col == 3) or (bank == "novapay" and col == 1):
                    cell.number_format = "0.00"
        stream = BytesIO()
        book.save(stream)
        return stream.getvalue()
    finally:
        book.close()


def write_new_files(output_dir: Path, workbooks: dict[tuple[str, str], bytes]) -> list[Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    # Use one suffix for the entire batch and preserve earlier files.
    suffix = ""
    batch = 1
    while any((output_dir / f"{bank}-import-payments-{payer}{suffix}.xlsx").exists()
              for bank, payer in workbooks):
        batch += 1
        suffix = f"-{batch}"
    written: list[Path] = []
    try:
        for (bank, payer), data in workbooks.items():
            path = output_dir / f"{bank}-import-payments-{payer}{suffix}.xlsx"
            with path.open("xb") as stream:
                written.append(path)
                stream.write(data)
    except Exception:
        for path in written:
            path.unlink(missing_ok=True)
        raise
    return written


def main() -> int:
    parser = argparse.ArgumentParser(description="Заполнение шаблонов monobank и NovaPay из PDF-счетов")
    parser.add_argument("--input-dir", type=Path, default=DEFAULT_INVOICE_DIR, help="Папка с PDF и шаблонами")
    parser.add_argument("--bank", choices=("monobank", "novapay", "both"),
                        help="Банк, по умолчанию оба")
    parser.add_argument("--template", type=Path, help="Другой шаблон для одного банка")
    parser.add_argument("--output-dir", type=Path, help="Папка результата, по умолчанию папка PDF")
    parser.add_argument("--dry-run", action="store_true", help="Только проверить данные и шаблоны")
    args = parser.parse_args()
    selection = args.bank or ("monobank" if args.template else "both")
    banks = list(BANK_HEADERS) if selection == "both" else [selection]
    output_dir = args.output_dir or args.input_dir
    try:
        if args.template and len(banks) != 1:
            raise ValueError("--template требует выбора одного банка")
        templates = {
            bank: args.template or args.input_dir / f"{bank}-import-payments.xlsx"
            for bank in banks
        }
        for template in templates.values():
            if not template.is_file():
                raise ValueError(f"шаблон не найден: {template}")
        payments = read_payments(args.input_dir)
        groups: dict[str, list[Payment]] = defaultdict(list)
        for payment in payments:
            groups[payment.payer].append(payment)
        workbooks = {
            (bank, payer): build_workbook(templates[bank], groups[payer], bank)
            for bank in banks for payer in sorted(groups)
        }
        for payer in sorted(groups):
            totals: dict[str, Decimal] = defaultdict(Decimal)
            for payment in groups[payer]:
                totals[payment.currency] += payment.amount
            summary = ", ".join(f"{amount:.2f} {currency}" for currency, amount in sorted(totals.items()))
            print(f"{payer}: {len(groups[payer])} платеж(ей), {summary}")
        if args.dry_run:
            print("Проверка завершена. Файлы не созданы.")
        else:
            for path in write_new_files(output_dir, workbooks):
                print(f"Создан: {path}")
        return 0
    except Exception as exc:
        print(f"Ошибка: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())



