from venv import logger

from prefect import flow
import os
import sys
import pandas as pd
from pathlib import Path
import json
import csv
from neo4j import GraphDatabase
parent_dir = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
sys.path.append(parent_dir)
from src.neo4j_data_tools import (
    DBCypherQueryDCC,
)
from src.utils import DataFrame, file_ul, get_time, folder_ul, get_secret_centralized_worker, get_date, get_logger
from src.s3_ccdi_to_dbgap import DD_dataframe, check_participant_unique, create_meta_json, check_mapping


def pull_dcc_dbgap_submission_from_db(
    tx, study_id: str, logger
) -> None:
    """Loops through a list of node labels and pulls data from a neo4j DB
    
    `tx` is a neo4j transaction (or session) with a .run() method.
    Returns the list of file paths written.
    """

    queries = {
        "consent_group_map": DBCypherQueryDCC.consent_group_map_study_cypher_query,
        "participant_consent_group_map": DBCypherQueryDCC.all_consent_participants_mapping_study_cypher_query,
        "participant_sample_map": DBCypherQueryDCC.all_participants_samples_mapping_study_cypher_query,
    }

    out_dir = "data_pulled_" + get_time()
    os.makedirs(out_dir, exist_ok=True)

    written = []
    for name, template in queries.items():
        cypher = template.format(study_id=study_id)
        result = tx.run(cypher)

        # Consume inside the transaction: the Result is a lazy cursor
        columns = list(result.keys())
        rows = [record.values() for record in result]

        out_path = os.path.join(out_dir, f"{study_id}_{name}.csv")
        with open(out_path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(columns)
            writer.writerows(rows)

        msg = f"{name}: {len(rows)} rows -> {out_path}"
        print(msg)
        if logger:
            logger.info(msg)
        written.append(out_path)
    return out_dir, written

@flow(log_prints=True)
def prepare_sc(
    participant_consent_file: str, 
    consent_map: dict, logger
) -> pd.DataFrame:
    """Prepare subject consent df"""

    # extract participant, sex, and consent columns
    participant_sheet = pd.read_csv(participant_consent_file)
    subject_consent = participant_sheet[["participant_id", "sex_at_birth", "consent_group_id"]]
    subject_consent = subject_consent.rename(
        columns={"participant_id": "SUBJECT_ID", "sex_at_birth": "SEX"}
    )
    # convert consent group id (an alphanumeric) to consent group number (an integer)
    subject_consent["CONSENT"] = subject_consent["consent_group_id"].map(consent_map)
    subject_consent = subject_consent.drop(columns=["consent_group_id"])

    subject_consent["SEX"][subject_consent["SEX"].str.contains("Female")] = "2"
    subject_consent["SEX"][subject_consent["SEX"].str.contains("Male")] = "1"
    subject_consent.loc[~subject_consent["SEX"].isin(["1", "2"]), "SEX"] = "UNK"
    # reorder column names
    subject_consent = subject_consent[["SUBJECT_ID", "CONSENT", "SEX"]]
    # drop rows with empty SUBJECT_ID and drop duplicates
    subject_consent = (
        subject_consent.dropna(subset=["SUBJECT_ID"])
        .drop_duplicates()
        .reset_index(drop=True)
    )
    logger.info(
        f"Number of unique participants in participant sheet: {subject_consent.shape[0]}"
    )
    return subject_consent


@flow(log_prints=True)
def prepare_ssm(participant_sample_file: str, logger) -> pd.DataFrame:
    """Prepare subject sample mapping df"""
    participant_sample_sheet = pd.read_csv(participant_sample_file)
    subject_sample_mapping = participant_sample_sheet[["participant_id", "sample_id"]]
    subject_sample_mapping = subject_sample_mapping.rename(
        columns={"participant_id": "SUBJECT_ID", "sample_id": "SAMPLE_ID"}
    )
    # drop rows with empty SUBJECT_ID or SAMPLE_ID and drop duplicates
    subject_sample_mapping = (
        subject_sample_mapping.dropna(subset=["SUBJECT_ID", "SAMPLE_ID"])
        .drop_duplicates()
        .reset_index(drop=True)
    )
    logger.info(
        f"Number of unique participant-sample mappings: {subject_sample_mapping.shape[0]}"
    )
    return subject_sample_mapping

@flow(log_prints=True)
def prepare_sa(
    participant_sample_file, logger
) -> DataFrame:
    """Extract sample attribute df and only keep
    sample ids derived from participant
    """
    participant_sample = pd.read_csv(participant_sample_file)
    sample_attribute = participant_sample[["sample_id", "sample_tumor_status"]].rename(
        columns={"sample_id": "SAMPLE_ID", "sample_tumor_status": "SAMPLE_TUMOR_STATUS"}
    )
    sample_attribute = (
        sample_attribute.dropna(subset=["SAMPLE_ID"])
        .drop_duplicates()
        .reset_index(drop=True)
    )
    return sample_attribute


@flow(log_prints=True)
def dbgap_submission_from_db(
    bucket: str,
    runner: str,
    study_id: str,
    database_account_id: str,
    database_secret_path: str,
    database_secret_key_ip: str,
    database_secret_key_username: str,
    database_secret_key_password: str,
) -> None:
    logger = get_logger(loggername="CCDI_to_dbGaP_submission", log_level="info")
    logger_filename = "CCDI_to_dbGaP_submission_" + get_date() + ".log"

    logger.info("Getting uri, username and password parameter from AWS")
    # get uri, username, and password value
    uri = get_secret_centralized_worker(
        secret_path_name=database_secret_path,
        secret_key_name=database_secret_key_ip,
        account=database_account_id,
    )
    username = get_secret_centralized_worker(
        secret_path_name=database_secret_path,
        secret_key_name=database_secret_key_username,
        account=database_account_id,
    )
    password = get_secret_centralized_worker(
        secret_path_name=database_secret_path,
        secret_key_name=database_secret_key_password,
        account=database_account_id,
    )

    print("Pulling data from database")
    # pull data from DCC for dbgap submission
    with GraphDatabase.driver(uri, auth=(username, password)) as driver:
        with driver.session() as session:
            db_pulled_folder, written_files = pull_dcc_dbgap_submission_from_db(session, study_id, logger=logger)

    logger.info(f"Data pulled to folder: {db_pulled_folder}")
    logger.info("Uploading db pulled data to bucket")

    upload_foldername = runner.strip("/") + f"/dbgap_submission_{study_id}_" + get_time()

    folder_ul(
            local_folder=db_pulled_folder,
            bucket=bucket,
            destination=upload_foldername,
            sub_folder="",
        )
    logger.info(f"Data uploaded to bucket {bucket} at: {upload_foldername}")

    # prep consent mapping info
    [consent_map_file, participant_consent_map_file, participant_sample_map_file] = written_files
    
    consent_df = pd.read_csv(consent_map_file)
    required_cols = ["consent_group_id", "consent_group_name", "consent_group_suffix"]
        
    consent_df = consent_df[required_cols]
    if all(col in consent_df.columns for col in required_cols):
        consent_map = dict(zip(
            consent_df['consent_group_id'], 
            consent_df['consent_group_suffix'].str.replace('c', '', regex=False)
        ))
    
        # create the legend for what numbers correspond to what codes 
        # e.g. "1=GRU" "2=IRB" "3=HMB"
        consent_values_list = []
        for _, row in consent_df.iterrows():
            number = row['consent_group_suffix'].replace('c', '')
            name = row['consent_group_name']
            if name == "GRU":
                name = "General Research Use (GRU)"
            else:
                pass
            consent_values_list.append(f"{number}={name}")
        logger.info(f"Generated Consent Definitions: {consent_values_list}")

    else:
        logger.error("consent_group information missing from consent sheet")
        sys.exit()

    # add non-gru flag because it requires data curators to check with dbGaP for acceptable consent group names if the consent group is not GRU
        # Because consent_group is a node between study and participants, this is an enforced data node that must exist if participant node exists.
        # Therefore, we can assume that consent_value_list is not empty
    non_gru = False
    if consent_values_list != ["1=General Research Use (GRU)"]:
        non_gru = True
        # either the only item in consent_values_list is not GRU, or there are other consent group items that are not GRU
    else:
        pass

    # subject_consent df
    print("Preparing subject consent dataframe")
    subject_consent = prepare_sc(
        participant_consent_file=participant_consent_map_file,
        consent_map=consent_map,
        logger=logger,
    )

    # subject_sample df
    print("Preparing subject sample dataframe")
    subject_sample = prepare_ssm(participant_sample_file=participant_sample_map_file, logger=logger)

    # check if each participant only appears in one row
    print("Checking if each participant only appears in one row")
    check_participant_unique(sub_df=subject_consent, logger=logger)

    # sample_tumor df
    print("Preparing sample tumor dataframe")
    sample_tumor = prepare_sa(
        participant_sample_file=participant_sample_map_file, logger=logger
    )

    # create DD_dataframes and pass consent values to it 
    (
        subject_consent_dd_df,
        subject_sample_dd_df,
        sample_tumor_dd_df,
    ) = DD_dataframe(consent_values=consent_values_list).create_dd_all(
        subject_synonym=False, sample_synonym=False
    )

    # Check mapping error before output writing
    check_mapping(
        subject_consent=subject_consent,
        subject_sample=subject_sample,
        sample_tumor=sample_tumor,
        logger=logger,
    )

    print("Creating metadata dictionary")
    meta_dict = create_meta_json(study_id)

    # create output directory
    output_dir_path = os.path.join(
        os.getcwd(), study_id + "_dbGaP_submission_" + get_date()
    )
    Path(output_dir_path).mkdir(parents=True, exist_ok=True)
    logger.info(f"Created an output folder if not exist at {output_dir_path}")

    # create flag directory for non-GRU consent
    if non_gru:
        non_gru_dir_path = os.path.join(output_dir_path, "!!!NON-GRU_STUDY!!!")
        Path(non_gru_dir_path).mkdir(parents=True, exist_ok=True)
        # make a file in the non_gru directory
        with open(os.path.join(non_gru_dir_path, "!!!NON-GRU_STUDY!!!.txt"), "w") as f:
            f.write(f"This study either contains non-GRU consent or has consent group other than GRU. Here are the consent group values found in the manifest:{consent_values_list}\n\n Please check with dbGaP for acceptable consent group names (SC_DD.xlsx) before submission.")
        logger.warning(
            f"This is a Non-GRU Study. Created an output folder if not exist at {non_gru_dir_path}"
        )

    # write dd files
    print("Writing dbGaP DD files")
    logger.info("Writing 3 DD files")
    subject_consent_dd_df.to_excel(
        os.path.join(output_dir_path, "SC_DD.xlsx"), header=False, index=False
    )
    subject_sample_dd_df.to_excel(
        os.path.join(output_dir_path, "SSM_DD.xlsx"), header=False, index=False
    )
    sample_tumor_dd_df.to_excel(
        os.path.join(output_dir_path, "SA_DD.xlsx"), header=False, index=False
    )

    print("Writing dbGaP submission files: SC_DS, SSM_DS, SA_DS")
    logger.info("Writing SC_DS, SSM_DS, SA_DS files")
    # write txt files
    subject_consent.to_csv(
        os.path.join(output_dir_path, "SC_DS_" + study_id + "_dbGaP_submission.txt"),
        sep="\t",
        index=False,
    )
    subject_sample.to_csv(
        os.path.join(output_dir_path, "SSM_DS_" + study_id + "_dbGaP_submission.txt"),
        sep="\t",
        index=False,
    )
    sample_tumor.to_csv(
        os.path.join(output_dir_path, "SA_DS_" + study_id + "_dbGaP_submission.txt"),
        sep="\t",
        index=False,
    )
    
    # write meta json to file
    print("Writing metadata.json")
    logger.info("Writing metadata.json")
    with open(os.path.join(output_dir_path, "metadata.json"), "w") as fp:
        json.dump(meta_dict, fp)
    
    # upload dbgap submission to the s3 bucket
    print("Uploading dbGaP submission and log file to S3 bucket")
    logger.info("Uploading dbGaP submission and log file to S3 bucket")
    folder_ul(
        local_folder=output_dir_path,
        bucket=bucket,
        destination=upload_foldername,
        sub_folder="",
    )
    # upload logger file to the s3 bucket
    file_ul(
        bucket=bucket,
        output_folder=upload_foldername,
        sub_folder="",
        newfile=logger_filename
    )

    logger.info("Workflow finished!")
    print("Workflow finished!")
    return None