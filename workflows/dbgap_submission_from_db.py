from prefect import flow, get_run_logger
import os
import sys
import csv
from neo4j import GraphDatabase
parent_dir = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
sys.path.append(parent_dir)
from src.neo4j_data_tools import (
    DBCypherQueryDCC,
)
from src.utils import get_time, folder_ul, get_secret_centralized_worker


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
    return out_dir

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
    logger = get_run_logger()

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

    # pull data from DCC for dbgap submission
    with GraphDatabase.driver(uri, auth=(username, password)) as driver:
        with driver.session() as session:
            out_folder = pull_dcc_dbgap_submission_from_db(session, study_id, logger=logger)

    logger.info(f"Data pulled to folder: {out_folder}")
    logger.info("Uploading db pulled data to bucket")

    upload_foldername = runner + f"/dbgap_submission_{study_id}_" + get_time()

    folder_ul(
            local_folder=out_folder,
            bucket=bucket,
            destination=upload_foldername,
            sub_folder="",
        )
    logger.info(f"Data uploaded to bucket {bucket} at: {upload_foldername}")

    return None