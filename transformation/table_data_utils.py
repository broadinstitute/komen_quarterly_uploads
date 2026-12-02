"""Utilities for building and normalizing Terra table data from CSV rows."""

import re
from datetime import datetime
from pathlib import Path
from typing import Optional

from csv_schemas import CSV_SCHEMA_MAP
from csv_schemas.sub_models import ResearcherProjectMetadata

# Matches the dynamic metadata filename, e.g. researcher_id_62_project_id_115_metadata.csv
_METADATA_CSV_PATTERN = re.compile(r"^researcher_id_\d+_project_id_\d+_metadata\.csv$")

# Zero-pad every synthetic row id to this many digits so that sorting a Terra table by its id
# column (which Terra treats as text) matches numeric order, e.g. "000025" sorts before
# "000826". Fixed (rather than sized to each table's own row count) so that re-uploading the
# same table with a different row count — e.g. a --force re-run after a corrected CSV adds or
# removes a row — doesn't shift every id's width and leave stale, differently-padded duplicate
# rows behind (Terra upserts match on the id column's exact string value). 6 digits comfortably
# covers any realistic table size here.
ROW_ID_WIDTH = 6


def format_row_id(row_num: int) -> str:
    """Zero-pad a 1-based row number to ROW_ID_WIDTH digits, e.g. 25 -> '000025'."""
    return str(row_num).zfill(ROW_ID_WIDTH)


def get_table_name(csv_path: str) -> str:
    """Return the Terra table name for a CSV path."""
    return f"{Path(csv_path).stem}_table"


def get_table_id_column(table_name: str) -> str:
    """Return the Terra row id column name for a Terra table."""
    return f"{table_name}_id"


def get_model_for_filename(filename: str):
    """Return the pydantic model used to validate and coerce a CSV row."""
    if _METADATA_CSV_PATTERN.match(filename):
        return ResearcherProjectMetadata
    return CSV_SCHEMA_MAP.get(filename)


# Individuals aged this many years or older have their age / birth year masked.
MASKING_AGE_THRESHOLD = 90
MASKED_AGE_VALUE = f">{MASKING_AGE_THRESHOLD - 1}"

# CSV filename -> columns holding an age that must be masked for individuals 90 and older.
AGE_COLUMNS_TO_MASK: dict[str, tuple[str, ...]] = {
    "demographics.csv": ("age_at_diagnosis",),
    "family_history_biological_father.csv": ("father_death_age",),
    "family_history_biological_mother.csv": ("mother_death_age",),
    "family_history_biological_siblings.csv": ("sibling_death_age",),
}

# CSV filename -> columns holding a birth year that must be masked for individuals born too long ago.
BIRTH_YEAR_COLUMNS_TO_MASK: dict[str, tuple[str, ...]] = {
    "demographics.csv": ("birth_year",),
    "patient_profile_eligibility.csv": ("date_of_birth",),
}


def mask_age(value: object) -> object:
    """Return ">89" if value is an age of 90 or older; otherwise return value unchanged."""
    if value is None:
        return value
    try:
        age = float(str(value).strip())
    except ValueError:
        return value
    return MASKED_AGE_VALUE if age >= MASKING_AGE_THRESHOLD else value


def get_birth_year_cutoff(current_year: Optional[int] = None) -> int:
    """Earliest unmasked birth year, e.g. 1937 in 2026 (current year minus 89)."""
    current_year = current_year or datetime.now().year
    return current_year - (MASKING_AGE_THRESHOLD - 1)


def mask_birth_year(value: object, current_year: Optional[int] = None) -> object:
    """Return "<{cutoff}" if value is a birth year before the cutoff year; otherwise return value unchanged."""
    if value is None:
        return value
    try:
        year = int(str(value).strip())
    except ValueError:
        return value
    cutoff = get_birth_year_cutoff(current_year)
    return f"<{cutoff}" if year < cutoff else value


def mask_row_for_privacy(row: dict, filename: str) -> dict:
    """Mask ages and birth years of individuals aged 90+ in the columns configured for this CSV."""
    row = dict(row)
    for column in AGE_COLUMNS_TO_MASK.get(filename, ()):
        if column in row:
            row[column] = mask_age(row[column])
    for column in BIRTH_YEAR_COLUMNS_TO_MASK.get(filename, ()):
        if column in row:
            row[column] = mask_birth_year(row[column])
    return row


def normalize_row_for_table_upload(row: dict, filename: str) -> dict:
    """Validate and coerce a CSV row using the schema mapped to the filename, masking ages 90+."""
    model = get_model_for_filename(filename)
    return mask_row_for_privacy(row=model(**row).model_dump(mode="python"), filename=filename)


def convert_csv_rows_to_table_data(
    csv_path: str,
    file_contents: list[dict],
) -> dict[str, dict[str, object]]:
    """
    Convert one CSV's row dictionaries into the batch-upsert payload Terra expects.

    Each row gets a synthetic row id column named ``{table_name}_id`` whose value
    is the 1-based row number from the source CSV.

    Returns an empty dict if file_contents has no rows so that callers never
    create or expect a table for a CSV that contains only a header.
    """
    if not file_contents:
        return {}

    filename = Path(csv_path).name
    table_name = get_table_name(csv_path)
    table_id_column = get_table_id_column(table_name)

    row_data = []
    for row_num, row in enumerate(file_contents, start=1):
        row_data.append(
            {
                table_id_column: format_row_id(row_num),
                **normalize_row_for_table_upload(row=row, filename=filename),
            }
        )
    return {
        table_name: {
            "table_id_column": table_id_column,
            "row_data": row_data,
        }
    }


def create_sequencing_files_table_data(
    participant_files: dict[str, dict[str, Optional[str]]],
) -> dict[str, dict[str, object]]:
    """Create the batch-upsert payload for the sequencing files table."""
    table_name = "sequencing_files_table"
    table_id_column = get_table_id_column(table_name)
    file_columns = [
        "cram",
        "crai",
        "cram_md5",
        "gvcf",
        "gvcf_tbi",
        "vcf",
        "vcf_md5",
        "vcf_tbi",
        "mapping_metrics",
        "coverage_metrics",
        "vc_metrics",
    ]

    row_data = []
    for row_num, (participant_id, files) in enumerate(sorted(participant_files.items()), start=1):
        row = {
            table_id_column: format_row_id(row_num),
            "participant_id": participant_id,
        }
        for file_column in file_columns:
            row[file_column] = files.get(file_column) or "NA"
        row_data.append(row)

    return {
        table_name: {
            "table_id_column": table_id_column,
            "row_data": row_data,
        }
    }
