"""
Main script for Komen Quarterly Uploads.

This script validates CSV datasets from a Google bucket, creates Terra workspaces,
converts CSV rows into Terra table payloads, and uploads all metadata with batch upsert.
"""

import logging
import re
import hashlib
from pathlib import Path
from argparse import ArgumentParser, Namespace
from typing import Optional

from ops_utils.request_util import RunRequest
from ops_utils.terra_util import TerraWorkspace, TerraGroups, MEMBER, ADMIN
from ops_utils.token_util import Token
from ops_utils.gcp_utils import GCPCloudFunctions

from constants import (
    BILLING_PROJECT,
    METADATA_BUCKET,
    GENOMICS_BUCKET,
    PARTICIPANT_TO_SAMPLE_MAPPING_FILE_PATH,
    GENOMICS_FILE_ACCESS_CSV,
    RESEARCHER_ID_TO_EMAIL_MAPPING,
    GENOMICS_FILE_ACCESS_GROUP_NAME,
    RESEARCH_ADMIN_GROUP_EMAIL,
    KOMEN_SUPER_ADMINS_GROUP_EMAIL,
    SUBWORKSPACE_GENERAL_RELEASE_NOTES_FILE,
    MAIN,
    SUB,
    ALL,
    VIEW_DATA_NOTEBOOK_FILE,
    MAPPING_CHECK_RAN,
    MAPPING_CHECK_SKIPPED,
)
from csv_schemas import MAIN_ONLY_CSVS
from models.data_models import DatasetInfo
from utilities import (
    list_bucket_path_and_parse_dataset_info,
    extract_all_participant_ids_from_files,
    get_cloud_csv_contents_as_dict,
    get_expected_main_table_names,
    get_expected_sub_table_names,
    load_participant_to_sample_mapping,
    create_calculated_age_diagnosis_table_data,
    get_main_workspace_name,
    load_release_notes,
    build_sub_workspace_description,
)
from validation.dataset_validator import DatasetValidator
from validation.participant_validator import ParticipantValidation
from workspace.workspace_manager import WorkspaceManager
from transformation.table_data_utils import convert_csv_rows_to_table_data, create_sequencing_files_table_data
from transformation.genomics_file_checker import GenomicsFileChecker

logging.basicConfig(
    format="%(levelname)s: %(asctime)s : %(message)s", level=logging.INFO
)

# Relative filename (written to the task's working directory) that any participant/researcher
# mapping failures are recorded to. Declared as a WDL task output and read back by
# CheckMappingFailures, which fails the workflow run if this file is non-empty.
MAPPING_FAILURES_FILENAME = "mapping_failures.txt"

# Relative filename recording whether the mapping check actually ran this time. Holds a single
# word: MAPPING_CHECK_RAN or MAPPING_CHECK_SKIPPED (skipped when every workspace already has all
# its tables). Declared as a WDL task output so CheckMappingFailures (check_mapping_failures.py)
# can log which case happened, since an empty MAPPING_FAILURES_FILENAME looks the same either way.
MAPPING_CHECK_STATUS_FILENAME = "mapping_check_status.txt"


def write_mapping_check_status(status: str) -> None:
    """Write MAPPING_CHECK_RAN or MAPPING_CHECK_SKIPPED to MAPPING_CHECK_STATUS_FILENAME."""
    with open(MAPPING_CHECK_STATUS_FILENAME, "w") as f:
        f.write(f"{status}\n")


def get_args() -> Namespace:
    """Parse command line arguments."""
    parser = ArgumentParser(description="Find new csvs in SFTP site and create new workspaces and upload metadata to them")
    parser.add_argument(
        "--release_directory", "-r", required=True,
        help="Quarterly release directory to process, e.g. 'shareforcures_dataset_2026_07'"
    )
    parser.add_argument("--force", "-f", action="store_true",
                        help="Skip table existence checks and upload all data regardless of current workspace state")
    parser.add_argument("--dry_run", "-d", action="store_true",
                        help="Log what would happen without creating workspaces, uploading metadata, or modifying ACLs")
    parser.add_argument("--skip_acl", "-s", action="store_true",
                        help="Skip all ACL/group membership grants (workspace sharing and auth-domain membership). "
                             "Workspaces and data are still created/uploaded normally.")
    parser.add_argument("--workspace_scope", "-w", choices=[ALL, MAIN, SUB], default=ALL,
                        help=f"Which workspaces to create and upload: '{ALL}' (default), '{MAIN}' only, or '{SUB}' only")
    parser.add_argument(
        "--include_workspaces", "-i",
        nargs="+",
        help=(
            "Optional space-separated list of exact sub workspace names to create/upload. "
            "All other sub workspaces are skipped. "
            "If any name is not found in the dataset an error is raised."
        ),
    )
    parser.add_argument(
        "--exclude_workspaces", "-e",
        nargs="+",
        help=(
            "Optional space-separated list of exact sub workspace names to skip entirely. "
            "A warning is logged for any name not found in the dataset."
        ),
    )
    parser.add_argument(
        "--billing_project",
        help=f"Terra billing project to create/use workspaces under. Defaults to BILLING_PROJECT ('{BILLING_PROJECT}') from constants.py"
    )
    return parser.parse_args()


def build_researcher_email_lookup(researcher_id_mapping: list[dict]) -> dict[int, str]:
    """
    Build a researcher-id -> email lookup from the mapping CSV rows.

    Rows with invalid IDs are skipped with a warning.
    """
    researcher_email_lookup: dict[int, str] = {}
    for row in researcher_id_mapping:
        raw_researcher_id = (row.get("Researcher ID") or "").strip()
        email = (row.get("Email") or "").strip()
        if not raw_researcher_id or not email:
            continue
        try:
            researcher_id = int(raw_researcher_id)
        except ValueError:
            logging.warning(f"Skipping invalid Researcher ID in mapping row: {raw_researcher_id!r}")
            continue

        researcher_email_lookup[researcher_id] = email

    return researcher_email_lookup


def get_auth_domain_group_name(researcher_id: int, project_id: int, workspace_name: str) -> str:
    """
    Build the Terra auth-domain group name for a sub workspace.

    Format: researcher_id_{researcher_id}_project_id_{project_id}_{hash}, where hash is an
    8-char sha1 digest of the full workspace_name. The hash keeps the group name unique even
    if the same researcher_id/project_id combination reappears under a different workspace_name
    in a later quarterly release.
    """
    short_hash = hashlib.sha1(workspace_name.encode("utf-8")).hexdigest()[:8]
    return f"researcher_id_{researcher_id}_project_id_{project_id}_{short_hash}"


def setup_sub_workspace_auth_domain_groups(
    dataset_info: DatasetInfo,
    researcher_email_lookup: dict[int, str],
    request_util_obj: RunRequest,
    dry_run: bool = False,
) -> dict[str, str]:
    """
    Ensure every sub workspace has a corresponding auth-domain Terra group.

    For each sub workspace, this function:
    1) Creates the researcher_id_{id}_project_id_{id}_{hash} auth-domain group (continue_if_exists=True).
    2) Adds the requesting researcher as a MEMBER if they are not already present.
    3) Adds RESEARCH_ADMIN_GROUP_EMAIL and KOMEN_SUPER_ADMINS_GROUP_EMAIL as ADMIN if not already admins.

    Returns:
        Mapping of sub workspace name -> auth-domain group name.

    Raises:
        ValueError: If one or more researcher IDs cannot be mapped to emails.
    """
    auth_domain_by_workspace: dict[str, str] = {}
    missing_researcher_mappings: list[str] = []
    admin_group_emails = [RESEARCH_ADMIN_GROUP_EMAIL, KOMEN_SUPER_ADMINS_GROUP_EMAIL]

    terra_group = None if dry_run else TerraGroups(request_util=request_util_obj)

    for sub_dataset in dataset_info.sub_datasets:
        workspace_name = sub_dataset.workspace_name
        auth_domain_group = get_auth_domain_group_name(
            researcher_id=sub_dataset.researcher_id,
            project_id=sub_dataset.project_id,
            workspace_name=workspace_name,
        )
        auth_domain_by_workspace[workspace_name] = auth_domain_group

        researcher_email = researcher_email_lookup.get(sub_dataset.researcher_id)
        if not researcher_email:
            missing_researcher_mappings.append(
                f"researcher_id={sub_dataset.researcher_id} workspace='{workspace_name}'"
            )
            logging.error(
                f"Cannot configure auth domain for '{workspace_name}': "
                f"researcher ID {sub_dataset.researcher_id} missing from mapping ({RESEARCHER_ID_TO_EMAIL_MAPPING})"
            )
            continue

        if dry_run:
            logging.info(f"DRY RUN: Would create auth-domain group '{auth_domain_group}'")
            logging.info(f"DRY RUN: Would add '{researcher_email}' to '{auth_domain_group}' as MEMBER")
            for admin_email in admin_group_emails:
                logging.info(f"DRY RUN: Would add '{admin_email}' to '{auth_domain_group}' as ADMIN")
            continue

        # Create the auth-domain group first; if it exists already this is a no-op.
        terra_group.create_group(group_name=auth_domain_group, continue_if_exists=True)

        # Read current members/admins once so we only call add_user_to_group when needed.
        member_users = terra_group.check_group_members(group=auth_domain_group, role=MEMBER).json()
        admin_users = terra_group.check_group_members(group=auth_domain_group, role=ADMIN).json()
        existing_users = set(member_users + admin_users)

        if researcher_email:
            if researcher_email not in existing_users:
                terra_group.add_user_to_group(
                    group=auth_domain_group,
                    email=researcher_email,
                    role=MEMBER,
                    continue_if_exists=True,
                )
            else:
                logging.info(
                    f"User '{researcher_email}' already exists in auth-domain group '{auth_domain_group}' — skipping"
                )

        for admin_email in admin_group_emails:
            if admin_email not in admin_users:
                terra_group.add_user_to_group(
                    group=auth_domain_group,
                    email=admin_email,
                    role=ADMIN,
                    continue_if_exists=True,
                )
            else:
                logging.info(
                    f"Admin '{admin_email}' already exists in auth-domain group '{auth_domain_group}' — skipping"
                )

    if missing_researcher_mappings:
        raise ValueError(
            "Unable to configure auth-domain groups because researcher email mappings are missing for: "
            f"{missing_researcher_mappings}"
        )

    return auth_domain_by_workspace


def process_main_workspace(
    dataset_info: DatasetInfo,
    terra_workspace_obj: TerraWorkspace,
    workspace_manager: WorkspaceManager,
    participant_files: dict[str, dict[str, Optional[str]]],
    participant_ids: set[str],
    release_notes_content: Optional[str] = None,
    dry_run: bool = False,
    skip_acl: bool = False,
) -> None:
    """
    Process and upload data for the main workspace.

    The caller is responsible for ensuring this is only called when the workspace
    actually needs uploading — no table existence check is performed here.

    Args:
        dataset_info: Dataset information
        terra_workspace_obj: TerraWorkspace object for the main workspace
        workspace_manager: WorkspaceManager instance used for setting description and column order
        participant_files: Pre-checked dict of participant_id -> {file_type: path_or_None}
                           as returned by GenomicsFileChecker.check_all_participants().
        participant_ids: Set of all participant IDs
        release_notes_content: Contents of the release's release_notes.md, if present, to set as description.
        dry_run: If True, log what would be uploaded without actually uploading.
        skip_acl: If True, skip granting KOMEN_SUPER_ADMINS_GROUP_EMAIL and RESEARCH_ADMIN_GROUP_EMAIL owner access.
    """
    if release_notes_content:
        workspace_manager.set_workspace_description(terra_workspace_obj, release_notes_content)

    if dry_run:
        logging.info(f"DRY RUN: Would grant OWNER access to '{KOMEN_SUPER_ADMINS_GROUP_EMAIL}' on workspace '{terra_workspace_obj.workspace_name}'")
        logging.info(f"DRY RUN: Would grant WRITER access to '{RESEARCH_ADMIN_GROUP_EMAIL}' on workspace '{terra_workspace_obj.workspace_name}'")
    elif skip_acl:
        logging.info(f"SKIP ACL: Skipping workspace ACL grants for '{terra_workspace_obj.workspace_name}'")
    else:
        terra_workspace_obj.update_user_acl(
            email=KOMEN_SUPER_ADMINS_GROUP_EMAIL,
            access_level="OWNER",
            can_share=True,
            can_compute=True,
        )
        terra_workspace_obj.update_user_acl(
            email=RESEARCH_ADMIN_GROUP_EMAIL,
            access_level="WRITER",
            can_share=True,
            can_compute=True,
        )

    table_data = {}
    for csv_file_path in dataset_info.main_dataset_files:
        file_contents = dataset_info.main_file_contents_map[csv_file_path]
        table_data.update(
            convert_csv_rows_to_table_data(
                csv_path=csv_file_path,
                file_contents=file_contents,
            )
        )

    table_data.update(
        create_sequencing_files_table_data(
            participant_files=participant_files,
        )
    )

    # Add the calculated age at diagnosis table, which is derived from other existing columns
    table_data.update(
        create_calculated_age_diagnosis_table_data(
            file_contents_map=dataset_info.main_file_contents_map,
            unique_patient_ids=participant_ids
        )
    )

    logging.info(f"Built master sequencing files table data with {len(participant_files)} participants")
    if dry_run:
        logging.info(
            f"DRY RUN: Would upload {len(table_data)} table(s) to main workspace '{terra_workspace_obj.workspace_name}'"
        )
    else:
        workspace_manager.upload_table_data_to_workspace(terra_workspace_obj, table_data)
        logging.info(f"Completed upload to main workspace: {len(table_data)} tables")

def process_sub_workspaces(
    dataset_info: DatasetInfo,
    sub_workspace_metadata: list[dict],
    workspace_manager_obj: WorkspaceManager,
    all_participant_files: dict,
    genomics_access_metadata: list[dict],
    auth_domain_by_workspace: dict[str, str],
    gcp: GCPCloudFunctions,
    workspaces_needing_upload: set[str],
    subworkspace_general_notes_template: str,
    release_notes_content: Optional[str] = None,
    dry_run: bool = False,
    skip_acl: bool = False,
) -> list[str]:
    """
    Process and upload data for all sub workspaces.

    The caller is responsible for pre-filtering via workspaces_needing_upload so that
    no table existence checks are repeated here.

    Args:
        dataset_info: Dataset information
        sub_workspace_metadata: List of dictionaries with sub workspace name, participant set,
            the TerraWorkspace object, and a set of all patient_id records
        workspace_manager_obj: WorkspaceManager instance
        all_participant_files: Full dict of participant_id -> {file_type: path_or_None}
                               as returned by GenomicsFileChecker.check_all_participants().
                               Filtered per workspace inside this function.
        genomics_access_metadata: List of all researchers with clearance for genomics file access
        auth_domain_by_workspace: Dict mapping sub workspace name -> auth-domain group name. The
            group (which contains the requesting researcher) is granted READER on the workspace,
            so the researcher gets access through group membership rather than an individual grant.
        gcp: Shared GCPCloudFunctions instance
        workspaces_needing_upload: Set of workspace names that need uploading (pre-determined by caller)
        subworkspace_general_notes_template: General sub-workspace description template, with
            {researcher_id}, {research_project_id} and {project_title} placeholders filled in per sub dataset.
        release_notes_content: Contents of the release's release_notes.md, if present, appended
            to the description of every sub workspace.
        dry_run: If True, log what would be uploaded/modified without actually doing it.

    Returns:
        List of mapping failure strings. Currently always empty: missing researcher email
        mappings are caught earlier by setup_sub_workspace_auth_domain_groups.
    """
    mapping_failures = []

    for sub_dataset in dataset_info.sub_datasets:
        if sub_dataset.workspace_name not in workspaces_needing_upload:
            logging.info(f"Skipping sub workspace '{sub_dataset.workspace_name}' — all tables already present")
            continue

        ws_meta = [a for a in sub_workspace_metadata if a["workspace_name"] == sub_dataset.workspace_name][0]
        sub_workspace_terra_obj = ws_meta["sub_workspace_terra_obj"]

        researcher_id = None
        for csv_file_path in sub_dataset.files:
            if re.match(r"^researcher_id_\d+_project_id_\d+_metadata\.csv$", Path(csv_file_path).name):
                project_metadata = get_cloud_csv_contents_as_dict(csv_file_path, gcp)
                researcher_id = int([row["researcher_id"] for row in project_metadata][0])
                if researcher_id != sub_dataset.researcher_id:
                    logging.warning(f"Researcher ID mismatch in {csv_file_path}: expected {sub_dataset.researcher_id}, found {researcher_id}")

        has_genomics_access = researcher_id in {int(user["Researcher ID"]) for user in genomics_access_metadata}

        sub_workspace_description = build_sub_workspace_description(
            subworkspace_general_notes_template=subworkspace_general_notes_template,
            researcher_id=sub_dataset.researcher_id,
            project_id=sub_dataset.project_id,
            project_title=sub_dataset.project_name,
            release_notes_content=release_notes_content,
        )
        workspace_manager_obj.set_workspace_description(sub_workspace_terra_obj, sub_workspace_description)

        table_data = {}
        for csv_file_path in sub_dataset.files:
            # patient_enrollment_status.csv exists in sub directories but only uploads to the main workspace.
            if Path(csv_file_path).name not in MAIN_ONLY_CSVS:
                file_contents = sub_dataset.file_contents_map[csv_file_path]
                table_data.update(
                    convert_csv_rows_to_table_data(
                        csv_path=csv_file_path,
                        file_contents=file_contents,
                    )
                )
                # Add the calculated age at diagnosis table, which is derived from other existing columns
                table_data.update(
                    create_calculated_age_diagnosis_table_data(
                        file_contents_map=sub_dataset.file_contents_map,
                        unique_patient_ids=ws_meta["patient_ids"],
                    )
                )

        if has_genomics_access:
            logging.info("Researcher has genomics access - building sequencing files table data for sub workspace")
            participant_files = {p: all_participant_files[p] for p in ws_meta["participants"] if p in all_participant_files}
            table_data.update(
                create_sequencing_files_table_data(
                    participant_files=participant_files,
                )
            )
        else:
            logging.info("Researcher does not have genomics access - skipping sequencing files table for sub workspace")
        if dry_run:
            logging.info(
                f"DRY RUN: Would upload {len(table_data)} table(s) to sub workspace '{sub_dataset.workspace_name}'"
            )
        else:
            workspace_manager_obj.upload_table_data_to_workspace(sub_workspace_terra_obj, table_data)
            logging.info(f"Completed upload to {sub_dataset.workspace_name}: {len(table_data)} tables")

        # Share with the auth-domain group rather than the researcher directly. The researcher is a
        # MEMBER of this group (see setup_sub_workspace_auth_domain_groups), so they get READER
        # through the group, and anyone added to the group later gets the same access.
        auth_domain_group_email = f"{auth_domain_by_workspace[sub_dataset.workspace_name]}@firecloud.org"
        if dry_run:
            logging.info(f"DRY RUN: Would grant READER access to '{auth_domain_group_email}' on workspace '{sub_dataset.workspace_name}'")
            logging.info(f"DRY RUN: Would grant OWNER access to '{RESEARCH_ADMIN_GROUP_EMAIL}' on workspace '{sub_dataset.workspace_name}'")
        elif skip_acl:
            logging.info(f"SKIP ACL: Skipping workspace ACL grants for '{sub_dataset.workspace_name}'")
        else:
            sub_workspace_terra_obj.update_user_acl(
                email=auth_domain_group_email,
                access_level="READER",
                can_share=False,
                can_compute=False,
            )
            sub_workspace_terra_obj.update_user_acl(email=RESEARCH_ADMIN_GROUP_EMAIL, access_level="OWNER")

    return mapping_failures



def add_researchers_with_genomics_access_to_group(file_access_contents: list[dict], request_util_obj: RunRequest, dry_run: bool = False) -> None:
    emails_with_genomic_file_access = [row["Email"] for row in file_access_contents]
    if dry_run:
        logging.info(f"DRY RUN: Would add {len(emails_with_genomic_file_access)} researcher(s) to group '{GENOMICS_FILE_ACCESS_GROUP_NAME}'")
        return
    terra_group = TerraGroups(request_util=request_util_obj)
    group_members = terra_group.check_group_members(group=GENOMICS_FILE_ACCESS_GROUP_NAME, role=MEMBER).json()
    admin_members = terra_group.check_group_members(group=GENOMICS_FILE_ACCESS_GROUP_NAME, role=ADMIN).json()
    for email in emails_with_genomic_file_access:
        # Do not add users who are already members or admins of the group
        if email not in admin_members + group_members:
            terra_group.add_user_to_group(
                group=GENOMICS_FILE_ACCESS_GROUP_NAME,
                email=email,
                role=MEMBER,
                continue_if_exists=True
            )
        else:
            logging.info(f"User '{email}' already has access to genomics files group '{GENOMICS_FILE_ACCESS_GROUP_NAME}' — skipping")


def leave_created_workspaces(
    main_workspace: Optional[TerraWorkspace],
    sub_workspaces: dict[str, TerraWorkspace],
    dry_run: bool = False,
    skip_acl: bool = False,
) -> None:
    """
    Remove the current user/service account from every workspace created during this run.

    This must be the final step taken against any workspace — once it runs, the running
    identity no longer has access, leaving ownership with RESEARCH_ADMIN_GROUP_EMAIL and
    the researcher/Komen admin groups instead.
    """
    workspaces = ([main_workspace] if main_workspace else []) + list(sub_workspaces.values())
    for workspace in workspaces:
        if dry_run:
            logging.info(f"DRY RUN: Would remove current user from workspace '{workspace.workspace_name}'")
        elif skip_acl:
            logging.info(f"SKIP ACL: Skipping self-removal from workspace '{workspace.workspace_name}'")
        else:
            logging.info(f"Removing current user from workspace '{workspace.workspace_name}'")
            workspace.leave_workspace(ignore_direct_access_error=True)




def main():
    """Main execution function."""
    args = get_args()
    force = args.force
    dry_run = args.dry_run
    skip_acl = args.skip_acl
    workspace_scope = args.workspace_scope
    if dry_run:
        logging.info("DRY RUN mode enabled — no workspaces will be created, no data will be uploaded")
    if skip_acl:
        logging.info("SKIP ACL mode enabled — workspaces and data will be created/uploaded but no ACL/group grants will be made")
    logging.info(f"Workspace scope: '{workspace_scope}'")

    release_directory = args.release_directory
    main_workspace_name = get_main_workspace_name(release_directory)
    logging.info(f"Processing release directory '{release_directory}' -> main workspace '{main_workspace_name}'")

    include_workspaces = args.include_workspaces
    if include_workspaces:
        logging.info(f"Include filter active — will only process: {include_workspaces}")

    exclude_workspaces = args.exclude_workspaces
    if exclude_workspaces:
        logging.info(f"Exclude filter active — will skip: {exclude_workspaces}")

    # Single shared GCP client used throughout
    gcp = GCPCloudFunctions()

    # Release-specific release_notes.md becomes the main workspace description and is appended
    # to every sub workspace's description. It is optional — a release may not have one.
    release_notes_content = load_release_notes(release_directory=release_directory, gcp=gcp)
    if release_notes_content:
        logging.info(f"Loaded release notes for '{release_directory}'")

    # General sub-workspace description template is required whenever sub workspaces are in scope.
    subworkspace_general_notes_template = None
    if workspace_scope in (ALL, SUB):
        subworkspace_general_notes_template = gcp.read_file(cloud_path=SUBWORKSPACE_GENERAL_RELEASE_NOTES_FILE)

    dataset_info = list_bucket_path_and_parse_dataset_info(
        bucket=METADATA_BUCKET,
        release_directory=release_directory,
        gcp=gcp,
        include_workspaces=include_workspaces,
        exclude_workspaces=exclude_workspaces,
    )
    
    # Initialize components
    dataset_validator = DatasetValidator()
    token = Token()
    request_util = RunRequest(token=token)

    # Validate all datasets
    if not dataset_validator.validate_all(dataset_info):
        logging.error("Dataset validation failed. Exiting.")
        exit(1)

    participant_validator = ParticipantValidation(dataset_info=dataset_info, workspace_scope=workspace_scope)
    if not participant_validator.run():
        logging.error("Participant validation failed. Exiting.")
        exit(1)

    # Initialize the workspace manager object
    workspace_manager = WorkspaceManager(
        request_util=request_util,
        billing_project=args.billing_project or BILLING_PROJECT,
        gcp_util=gcp,
        dry_run=dry_run,
    )

    researcher_id_mapping = get_cloud_csv_contents_as_dict(cloud_path=RESEARCHER_ID_TO_EMAIL_MAPPING, gcp=gcp)
    researcher_email_lookup = build_researcher_email_lookup(researcher_id_mapping)

    # Create the main workspace
    main_workspace_terra_obj = None
    if workspace_scope in (ALL, MAIN):
        main_workspace_terra_obj = workspace_manager.create_workspace(workspace_name=main_workspace_name)

    # Create sub workspaces
    sub_workspaces: dict[str, TerraWorkspace] = {}
    sub_workspace_auth_domains: dict[str, str] = {}
    if workspace_scope in (ALL, SUB):
        logging.info("Creating/validating auth-domain groups for sub workspaces")
        sub_workspace_auth_domains = setup_sub_workspace_auth_domain_groups(
            dataset_info=dataset_info,
            researcher_email_lookup=researcher_email_lookup,
            request_util_obj=request_util,
            dry_run=dry_run,
        )
        sub_workspaces = workspace_manager.create_all_sub_workspaces(
            dataset_info=dataset_info,
            auth_domain_by_workspace=sub_workspace_auth_domains,
        )

    # Load genomics access list early so we can correctly determine expected tables per sub workspace
    # before deciding whether uploads are needed (avoids falsely flagging missing sequencing_files_table
    # for researchers who don't have genomics access).
    genomics_access_contents = get_cloud_csv_contents_as_dict(GENOMICS_FILE_ACCESS_CSV, gcp)
    researchers_with_genomics_access = {int(row["Researcher ID"]) for row in genomics_access_contents}

    # Determine which workspaces actually need uploads before doing any heavy processing.
    # A workspace is skipped only if all its expected tables already exist (and --force is not set).
    if workspace_scope in (ALL, MAIN) and not dry_run:
        main_expected_tables = get_expected_main_table_names(
            dataset_info.main_dataset_files,
            file_contents_map=dataset_info.main_file_contents_map,
        )
        main_needs_upload = not workspace_manager.should_skip_uploads(main_workspace_terra_obj, main_expected_tables, force)
    elif workspace_scope in (ALL, MAIN):
        main_needs_upload = True  # dry_run always proceeds
    else:
        main_needs_upload = False

    sub_workspaces_needing_upload: set[str] = set()
    if workspace_scope in (ALL, SUB) and not dry_run:
        for sub_dataset in dataset_info.sub_datasets:
            sub_workspace_terra_obj = sub_workspaces[sub_dataset.workspace_name]
            # Derive expected table names using the shared utility; MAIN_ONLY_CSVS are excluded
            sub_expected_tables = get_expected_sub_table_names(
                sub_files=sub_dataset.files,
                file_contents_map=sub_dataset.file_contents_map,
                has_genomics_access=sub_dataset.researcher_id in researchers_with_genomics_access,
            )
            if not workspace_manager.should_skip_uploads(sub_workspace_terra_obj, sub_expected_tables, force):
                sub_workspaces_needing_upload.add(sub_dataset.workspace_name)
    elif workspace_scope in (ALL, SUB):
        sub_workspaces_needing_upload = {sd.workspace_name for sd in dataset_info.sub_datasets}  # dry_run always proceeds

    any_workspace_needs_upload = main_needs_upload or bool(sub_workspaces_needing_upload)

    if not any_workspace_needs_upload:
        logging.info("All workspaces already have all expected tables — nothing to upload.")
        logging.warning(
            "Skipping onyx/researcher mapping check because all workspaces and tables already exist. "
            "mapping_failures.txt will be empty, so CheckMappingFailures will pass even if mapping "
            "failures exist. Rerun with --force to re-run the mapping check."
        )
        # The WDL declares both files as task outputs, so they must exist even when we return
        # early (no mapping was attempted, so the failures file is empty).
        open(MAPPING_FAILURES_FILENAME, "w").close()
        write_mapping_check_status(MAPPING_CHECK_SKIPPED)
        leave_created_workspaces(
            main_workspace=main_workspace_terra_obj,
            sub_workspaces=sub_workspaces,
            dry_run=dry_run,
            skip_acl=skip_acl,
        )
        return

    # From here on, only runs if at least one workspace needs uploading.

    # Always extract all main participants regardless of scope — sub workspace participants
    # must be a subset of main, so we need the full main set to validate against.
    all_main_participants = extract_all_participant_ids_from_files(
        file_contents_map=dataset_info.main_file_contents_map
    )

    sub_workspace_metadata = []
    unknown_participant_failures = 0
    if workspace_scope in (ALL, SUB):
        for sub_dataset in dataset_info.sub_datasets:
            if sub_dataset.workspace_name not in sub_workspaces_needing_upload:
                continue
            sub_workspace_terra_obj = sub_workspaces[sub_dataset.workspace_name]
            logging.info(f"Extracting participant IDs from researcher_id_{sub_dataset.researcher_id}_project_id_{sub_dataset.project_id}")
            sub_participants = extract_all_participant_ids_from_files(
                file_contents_map=sub_dataset.file_contents_map
            )

            unknown_participants = sub_participants - all_main_participants
            if unknown_participants:
                for participant_id in sorted(unknown_participants):
                    logging.error(f"Participant '{participant_id}' in sub workspace '{sub_dataset.workspace_name}' not found in main workspace")
                    unknown_participant_failures += 1
            else:
                sub_workspace_metadata.append(
                    {
                        "workspace_name": sub_dataset.workspace_name,
                        "participants": sub_participants,
                        "sub_workspace_terra_obj": sub_workspace_terra_obj,
                        "patient_ids": sub_participants
                    }
                )
                logging.info(f"Workspace '{sub_dataset.workspace_name}' has {len(sub_participants)} participants — all present in main")

    if unknown_participant_failures:
        raise ValueError(
            f"{unknown_participant_failures} participant(s) across sub workspaces are not present in the main workspace. "
            f"See error log entries above for details."
        )

    # Determine which participants to check genomics files for.
    # If main is being uploaded we need all main participants because they all appear in the
    # main sequencing_files_table. If only sub workspaces are being uploaded we only need the
    # union of participants across those workspaces.
    if main_needs_upload:
        participants_to_check = all_main_participants
        logging.info(f"Checking genomics files for all {len(participants_to_check)} main participants")
    else:
        participants_to_check = set()
        for ws_meta in sub_workspace_metadata:
            participants_to_check.update(ws_meta["participants"])
        logging.info(f"Checking genomics files for {len(participants_to_check)} participant(s) across {len(sub_workspace_metadata)} sub workspace(s) needing upload")

    participant_to_sample = load_participant_to_sample_mapping(gcp)
    if not participant_to_sample:
        logging.error("Failed to load participant to sample ID mapping. Exiting.")
        exit(1)

    genomics_checker = GenomicsFileChecker(
        gcp=gcp,
        participant_to_sample=participant_to_sample,
        genomics_bucket=GENOMICS_BUCKET,
    )
    all_participant_files = genomics_checker.check_all_participants(participants_to_check)

    # Record any participants that had no entry in the onyx mapping CSV
    mapping_failures = []
    for participant_id in participants_to_check:
        if participant_id not in all_participant_files:
            failure = (
                f"Participant '{participant_id}' not found in onyx mapping "
                f"({PARTICIPANT_TO_SAMPLE_MAPPING_FILE_PATH})"
            )
            mapping_failures.append(failure)
            logging.warning(failure)

    # Add researchers with clearance for genomics file access to the genomics access group
    logging.info(f"Adding researchers with genomics access to {GENOMICS_FILE_ACCESS_GROUP_NAME} group...")
    add_researchers_with_genomics_access_to_group(file_access_contents=genomics_access_contents, request_util_obj=request_util, dry_run=dry_run)
    logging.info("Completed adding researchers to genomics access group")

    # Process main workspace
    if workspace_scope in (ALL, MAIN) and main_needs_upload:
        workspace_manager.copy_notebook_into_workspace_bucket(
            terra_workspace_object=main_workspace_terra_obj, notebook_location=VIEW_DATA_NOTEBOOK_FILE
        )
        process_main_workspace(
            dataset_info=dataset_info,
            terra_workspace_obj=main_workspace_terra_obj,
            workspace_manager=workspace_manager,
            participant_files=all_participant_files,
            release_notes_content=release_notes_content,
            participant_ids=participants_to_check,
            dry_run=dry_run,
            skip_acl=skip_acl,
        )

    # Process sub workspaces
    if workspace_scope in (ALL, SUB) and sub_workspaces_needing_upload:
        for ws_name in sub_workspaces_needing_upload:
            workspace_manager.copy_notebook_into_workspace_bucket(
                terra_workspace_object=sub_workspaces[ws_name], notebook_location=VIEW_DATA_NOTEBOOK_FILE
            )
        sub_mapping_failures = process_sub_workspaces(
            dataset_info=dataset_info,
            sub_workspace_metadata=sub_workspace_metadata,
            workspace_manager_obj=workspace_manager,
            all_participant_files=all_participant_files,
            genomics_access_metadata=genomics_access_contents,
            auth_domain_by_workspace=sub_workspace_auth_domains,
            gcp=gcp,
            workspaces_needing_upload=sub_workspaces_needing_upload,
            subworkspace_general_notes_template=subworkspace_general_notes_template,
            release_notes_content=release_notes_content,
            dry_run=dry_run,
            skip_acl=skip_acl,
        )
        mapping_failures.extend(sub_mapping_failures)

    # Final step: remove the current user/service account from every workspace created during this run.
    leave_created_workspaces(
        main_workspace=main_workspace_terra_obj,
        sub_workspaces=sub_workspaces,
        dry_run=dry_run,
        skip_acl=skip_acl,
    )

    logging.info(
        f"Successfully processed "
        f"{'1 main workspace' if workspace_scope in (ALL, MAIN) else '0 main workspaces'} and "
        f"{len(sub_workspace_metadata) if workspace_scope in (ALL, SUB) else 0} sub-workspace(s)"
    )

    # Written unconditionally (even when empty) rather than raised as a script failure: all
    # workspace creation and metadata uploads above already completed successfully by this
    # point, and a mapping failure here is a data-quality issue to flag to a human, not a
    # reason to fail the task — downstream steps (e.g. the questionnaire summary upload) should
    # still run. MAPPING_FAILURES_FILENAME is read back by CheckMappingFailures in the WDL,
    # which is what actually fails the workflow run if this file is non-empty.
    with open(MAPPING_FAILURES_FILENAME, "w") as f:
        for failure in mapping_failures:
            logging.error(f"MAPPING FAILURE: {failure}")
            f.write(f"{failure}\n")
    write_mapping_check_status(MAPPING_CHECK_RAN)

    if mapping_failures:
        logging.error(
            f"All workspace creation and metadata uploads completed successfully, but "
            f"{len(mapping_failures)} mapping failure(s) were encountered. "
            f"See MAPPING FAILURE log entries above and {MAPPING_FAILURES_FILENAME} for details."
        )

if __name__ == '__main__':
    main()
