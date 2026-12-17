from src.utils import (
    get_date,
    file_dl,
    folder_ul,
    get_time,
    dl_ccdi_template,
    CheckCCDI,
)
from dataclasses import dataclass
from prefect import flow, task, get_run_logger
from prefect.artifacts import create_markdown_artifact
from prefect.task_runners import ConcurrentTaskRunner
from prefect.task_runners import ThreadPoolTaskRunner
from prefect.cache_policies import NO_CACHE
from neo4j import GraphDatabase
from neo4j.exceptions import TransactionError
import pandas as pd
import numpy as np
import csv
import os
from typing import TypeVar, Dict, List, Union
import boto3
import json
import tempfile
import traceback
from botocore.exceptions import ClientError
import random
import itertools
import gc
import glob
import time

DataFrame = TypeVar("DataFrame")


def get_available_space() -> str:
    """Get the available space on the disk."""
    pages = os.sysconf("SC_PHYS_PAGES")
    page_size = os.sysconf("SC_PAGE_SIZE")
    total = pages * page_size
    avail_pages = os.sysconf("SC_AVPHYS_PAGES")
    available = avail_pages * page_size
    return f"Total: {total / (1024 ** 3):.2f}, Available: {available / (1024 ** 3):.2f}"


@dataclass
class Neo4jCypherQuery:
    """Dataclass for Cypher Query"""

    study_cypher_query: str = """
MATCH (startNode:{node_label} {{study_id: "{study_accession}"}})
WITH startNode, properties(startNode) AS props
UNWIND keys(props) AS propertyName
RETURN  startNode.id AS startNodeId,
    labels(startNode) AS startNodeLabels,
    propertyName AS startNodePropertyName,
    startNode[propertyName] AS startNodePropertyValue,
    startNode.study_id as study_id  
"""
    main_cypher_query_per_study_node: str = """
MATCH (startNode:{node_label})-[:of_{node_label}]-(linkedNode)-[*0..5]-(study:study {{study_id:"{study_accession}"}})
WITH study, startNode, linkedNode, properties(startNode) AS props
UNWIND keys(props) AS propertyName
RETURN startNode.id AS startNodeId, 
    labels(startNode) AS startNodeLabels, 
    propertyName AS startNodePropertyName, 
    startNode[propertyName] AS startNodePropertyValue, 
    linkedNode.id AS linkedNodeId, 
    labels(linkedNode) AS linkedNodeLabels, 
    study.study_id AS study_id
"""
    unique_nodes_query: str = """
MATCH (n)
RETURN DISTINCT labels(n) AS uniqueNodes
"""
    study_list_cypher_query: str = """
MATCH (n:study)
RETURN
    n.study_id as study_id
"""
    all_nodes_entries_study_cypher_query: str = """
MATCH (study:study {{study_id: "{study_id}"}})<-[*1..7]-(node)
RETURN labels(node) AS NodeLabel, COUNT(node) AS NodeCount
"""
    node_id_cypher_query_query: str = """
MATCH (study:study{{study_id:"{study_id}"}})<-[*1..7]-(node:{node})
RETURN node.id AS id
"""
    node_property_uniq_value: str = """
MATCH (n:{node})
RETURN DISTINCT n.{property} as uniqueValues
"""


@dataclass
class DBCypherQueryDCC:
    """Dataclass for Cypher Query"""

    study_cypher_query: str = """
MATCH (startNode:{node_label} {{study_id: "{study_accession}"}})
RETURN
    startNode.guid              AS startNodeId,
    labels(startNode)           AS startNodeLabels,
    startNode.study_id          AS study_id,
    properties(startNode)       AS startNodeProperties
"""
    main_cypher_query_per_study_node: str = """
MATCH (study:study {{study_id:"{study_accession}"}})
MATCH (study)<-[*0..5]-(linkedNode)<-[:of_{node_label}]-(startNode:{node_label})
RETURN DISTINCT
    startNode.guid              AS startNodeId,
    labels(startNode)           AS startNodeLabels,
    linkedNode.guid             AS linkedNodeId,
    labels(linkedNode)          AS linkedNodeLabels,
    study.study_id              AS study_id,
    properties(startNode)       AS startNodeProperties
"""
    unique_nodes_query: str = """
MATCH (n)
RETURN DISTINCT labels(n) AS uniqueNodes
"""
    study_list_cypher_query: str = """
MATCH (n:study)
RETURN
    n.study_id as study_id
"""
    all_nodes_entries_study_cypher_query: str = """
MATCH (study:study {{study_id: "{study_id}"}})<-[*0..6]-(node)
RETURN labels(node) AS NodeLabel, COUNT(DISTINCT node) AS NodeCount
""" 
    node_id_cypher_query_query: str = """
MATCH (study:study{{study_id:"{study_id}"}})<-[*1..7]-(node:{node})
RETURN DISTINCT node.guid AS id 
"""
    node_property_uniq_value: str = """
MATCH (n:{node})
RETURN DISTINCT n.{property} as uniqueValues
"""
    all_consent_participants_mapping_study_cypher_query: str = """
MATCH (study:study {{study_id: "{study_id}"}})<-[]-(c:consent_group)<-[]-(p:participant)
RETURN DISTINCT c.consent_group_id as consent_group_id, p.participant_id as participant_id, p.sex_at_birth as sex_at_birth
ORDER BY consent_group_id, participant_id
"""
    all_participants_samples_mapping_study_cypher_query: str = """
MATCH (study:study {{study_id: "{study_id}"}})<-[*0..3]-(participant:participant)<-[*0..4]-(sample:sample)
RETURN DISTINCT participant.participant_id AS participant_id,
                sample.sample_id AS sample_id, sample.sample_tumor_status as sample_tumor_status
ORDER BY participant_id, sample_id
"""
    consent_group_map_study_cypher_query: str = """
MATCH (study:study {{study_id: "{study_id}"}})<-[]-(c:consent_group)
RETURN DISTINCT c.consent_group_id as consent_group_id, c.consent_group_name as consent_group_name, c.consent_group_suffix AS consent_group_suffix
ORDER BY consent_group_id
"""
    


# dataclass for stats query pipeline
@dataclass
class StatsNeo4jCypherQuery:
    """Dataclass for Stat Related Cypher Queries"""

    #######################
    # STUDY LEVEL QUERIES #
    #######################

    # Query to obtain all unique studies in the database
    stats_get_unique_study_query: str = """
MATCH (s:study)
WITH s.study_id as study_id, s.study_name as study_name
RETURN DISTINCT study_id, study_name
"""

    # query to obtain the study estimated size
    stats_get_est_size_query: str = """
MATCH (s:study)
WHERE s.study_id = "{study_id}"
WITH labels(s) AS NodeType, COLLECT(s.size_of_data_being_uploaded) AS Value
RETURN NodeType, Value
"""

    # query to obtain the study curation status
    # TODO: remove when using DCC model
    stats_get_curation_status_query: str = """
MATCH (s:study)
WHERE s.study_id = "{study_id}"
WITH labels(s) AS NodeType, COLLECT(s.curation_status) AS Value
RETURN NodeType, Value
"""

    # Querty to obtain the study PI
    stats_get_pi_query: str = """
MATCH (study:study {{study_id: "{study_id}"}})-[*0..3]-(n:study_personnel {{personnel_type: "PI"}})
WITH labels(n) AS NodeType, COLLECT(n.personnel_name) AS Value
RETURN
    NodeType,
    Value
"""

    # Querty to obtain the study institution based on PI
    stats_get_institution_query: str = """
MATCH (study:study {{study_id: "{study_id}"}})-[*0..3]-(n:study_personnel {{personnel_type: "PI"}})
WITH labels(n) AS NodeType, COLLECT(n.institution) AS Value
RETURN
    NodeType,
    Value
"""

    # Querty to obtain prescence of clinical data in study
    stats_get_study_clinical: str = """
OPTIONAL MATCH (study:study {{study_id: "{study_id}"}})-[*0..6]-(n:clinical_measure_file)
WITH
    CASE 
        WHEN n IS NOT NULL THEN 'Yes'
        ELSE 'No'
    END AS Value,
    CASE
        WHEN n IS NOT NULL THEN labels(n)
        ELSE ['clinical_measure_file']
    END AS NodeType
RETURN DISTINCT
    NodeType,
    Value
"""

    # Querty to obtain prescence of pathology data in study
    stats_get_study_pathology: str = """
OPTIONAL MATCH (study:study {{study_id: "{study_id}"}})-[*0..6]-(n:pathology_file)
WITH
    CASE 
        WHEN n IS NOT NULL THEN 'Yes'
        ELSE 'No'
    END AS Value,
    CASE
        WHEN n IS NOT NULL THEN labels(n)
        ELSE ['pathology_file']
    END AS NodeType
RETURN DISTINCT
    NodeType,
    Value
"""

    # Querty to obtain prescence of radiology data in study
    stats_get_study_radiology: str = """
OPTIONAL MATCH (study:study {{study_id: "{study_id}"}})-[*0..6]-(n:radiology_file)
WITH
    CASE 
        WHEN n IS NOT NULL THEN 'Yes'
        ELSE 'No'
    END AS Value,
    CASE
        WHEN n IS NOT NULL THEN labels(n)
        ELSE ['radiology_file']
    END AS NodeType
RETURN DISTINCT
    NodeType,
    Value
"""

    # Querty to obtain prescence of methylation_array data in study
    stats_get_study_methylation_array: str = """
OPTIONAL MATCH (study:study {{study_id: "{study_id}"}})-[*0..6]-(n:methylation_array_file)
WITH
    CASE 
        WHEN n IS NOT NULL THEN 'Yes'
        ELSE 'No'
    END AS Value,
    CASE
        WHEN n IS NOT NULL THEN labels(n)
        ELSE ['methylation_array_file']
    END AS NodeType
RETURN DISTINCT
    NodeType,
    Value
"""

    # Querty to obtain prescence of cytogenomic data in study
    stats_get_study_cytogenomic: str = """
OPTIONAL MATCH (study:study {{study_id: "{study_id}"}})-[*0..6]-(n:cytogenomic_file)
WITH
    CASE 
        WHEN n IS NOT NULL THEN 'Yes'
        ELSE 'No'
    END AS Value,
    CASE
        WHEN n IS NOT NULL THEN labels(n)
        ELSE ['cytogenomic_file']
    END AS NodeType
RETURN DISTINCT
    NodeType,
    Value
"""

    # Query to get file count in study
    stats_get_study_file_count: str = """
WITH ['study_level_file'] AS NodeType
OPTIONAL MATCH (study:study {{study_id: "{study_id}"}})-[*0..6]-(n)
WHERE n.file_size IS NOT NULL AND n.dcf_indexd_guid IS NOT NULL
WITH COUNT(DISTINCT n.dcf_indexd_guid) AS Value, NodeType
RETURN DISTINCT
    NodeType,
    Value
"""

    # Query to get file size in study, based on unique file_urls
    stats_get_study_file_size: str = """
WITH ['study_level'] AS NodeType
MATCH (study:study {{study_id: "{study_id}"}})-[*0..6]-(n)
WHERE n.file_size IS NOT NULL AND n.file_url IS NOT NULL
WITH n.file_url AS FileURL, 
    COLLECT(DISTINCT n.file_size) AS FileSizes,
    NodeType
WITH FileURL, REDUCE(totalSize = 0, size IN FileSizes | totalSize + size) AS TotalFileSize, NodeType
RETURN SUM(TotalFileSize) AS Value, NodeType
"""

    # Query to get the unique buckets found in each study
    stats_get_study_buckets: str = """
WITH ['study'] AS NodeType
MATCH (study:study {{study_id: "{study_id}"}})-[*0..6]-(n)
WHERE n.file_url IS NOT NULL
WITH n.file_url AS fileUrl, NodeType

// Split URL into parts
WITH split(fileUrl, "/") AS parts, NodeType

// Rebuild first 3 segments (adjust if needed)
WITH NodeType,
    parts[0] + "//" + parts[2] + "/" AS prefix

RETURN 
    NodeType,
    COLLECT(DISTINCT prefix) AS Value;
"""

    ######################
    # NODE LEVEL QUERIES #
    ######################

    # Query for study nodes
    stats_get_study_nodes: str = """
MATCH (study:study {{study_id: "{study_id}"}})<-[*0..6]-(n)
UNWIND labels(n) AS NodeLabel
RETURN DISTINCT NodeLabel
"""

    # Query to get all records per study in the database, with escaped curly braces
    stats_get_study_node_counts: str = """
MATCH (study:study {{study_id: "{study_id}"}})<-[*0..6]-(n:{node})
RETURN labels(n) AS NodeType, COUNT(n) AS Value
"""

    # Query to get file size
    stats_get_study_node_file_size: str = """
MATCH (study:study {{study_id: "{study_id}"}})<-[*0..6]-(n:{node})
WHERE n.file_size IS NOT NULL AND n.md5sum IS NOT NULL
WITH n.md5sum AS md5, n.file_size AS fileSize, labels(n) as NodeType
WITH md5, NodeType, MIN(fileSize) AS uniqueFileSize
RETURN
    NodeType,
    SUM(uniqueFileSize) AS Value
"""

    # Query to get library strategies
    stats_get_study_library_strategy: str = """
MATCH (study:study {{study_id: "{study_id}"}})<-[*0..6]-(n:{node})
WHERE n.file_size IS NOT NULL AND n.library_strategy IS NOT NULL
WITH study, COLLECT(DISTINCT n.library_strategy) AS Value, labels(n) as NodeType   
RETURN NodeType, Value
"""

    # Get file count by sequencing file library strategy
    stats_get_study_library_strategy_count: str = """
MATCH (study:study {{study_id: "{study_id}"}})<-[*0..6]-(n:{node})
WHERE n.file_size IS NOT NULL AND n.library_strategy IS NOT NULL AND n.file_url IS NOT NULL
WITH n.library_strategy AS NodeType, n.dcf_indexd_guid AS dcfGuid
WITH NodeType, COUNT(DISTINCT dcfGuid) AS Value
RETURN [NodeType] AS NodeType, Value
"""

    # Get file count by sequencing file library strategy
    stats_get_study_library_strategy_size: str = """
MATCH (study:study {{study_id: "{study_id}"}})<-[*0..6]-(n:{node})
WHERE n.file_size IS NOT NULL AND n.library_strategy IS NOT NULL AND n.file_url IS NOT NULL
WITH n.library_strategy AS NodeType, n.file_url AS fileUrl, n.file_size AS fileSize
WITH NodeType, fileUrl, MIN(fileSize) AS uniqueFileSize
WITH NodeType, SUM(uniqueFileSize) AS Value
RETURN [NodeType] AS NodeType, Value
"""


def get_aws_parameter(parameter_name: str, logger) -> Dict:
    """Returns response from calling simple system manager with a
    parameter name
    """
    # create simple system manager (SSM) client
    ssm_client = boto3.client("ssm")

    try:
        parameter_response = ssm_client.get_parameter(Name=parameter_name)
        logger.info(f"Fetching aws parameter {parameter_name} Done")
        # logger.info(
        #    f"Parameter info:\n{json.dumps(parameter_response, indent=4, default=str)}"
        # )
    except ClientError as err:
        ex_code = err.response["Error"]["Code"]
        ex_message = err.response["Error"]["Message"]
        logger.error(ex_code + ":" + ex_message)
        raise
    except Exception as error:
        logger.error(f"Fetching aws parameter {parameter_name} FAILED")
        logger.error("General exception noted.", exc_info=True)
        raise

    return parameter_response


def list_to_chunks(mylist: list, chunk_len: int) -> list:
    """Break a list into a list of chunks"""
    chunks = [
        mylist[i * chunk_len : (i + 1) * chunk_len]
        for i in range((len(mylist) + chunk_len - 1) // chunk_len)
    ]
    return chunks


@task
def cypher_query_parameters(
    uri_parameter: str, username_parameter: str, password_parameter: str, logger
) -> tuple:
    """Return the value of 3 parameters, which are used to access neo4j DB"""
    uri_reponse = get_aws_parameter(parameter_name=uri_parameter, logger=logger)
    username_response = get_aws_parameter(
        parameter_name=username_parameter, logger=logger
    )
    password_response = get_aws_parameter(
        parameter_name=password_parameter, logger=logger
    )
    return (
        uri_reponse["Parameter"]["Value"],
        username_response["Parameter"]["Value"],
        password_response["Parameter"]["Value"],
    )


def export_to_csv_per_node(
    tx, node_label: str, cypher_query: str, output_directory: str
):
    """Export query results to csv file per node of all studies present in DB"""
    # Run the main Cypher query with the specified node_label
    result = tx.run(cypher_query.format(node_label=node_label))

    output_file_path = os.path.join(output_directory, f"{node_label}_output.csv")

    with open(output_file_path, "w", newline="") as csvfile:
        csv_writer = csv.writer(csvfile)

        # Write header
        header = result.keys()
        csv_writer.writerow(header)

        # Write data rows
        for record in result:
            csv_writer.writerow(record.values())
    return None


def export_to_csv_per_node_per_study(
    tx, study_name: str, node_label: str, cypher_query: str, output_directory: str
) -> None:
    """Export query results to csv file per node per study present in DB"""
    # Run the main Cypher query with the specified node_label
    result = tx.run(
        cypher_query.format(node_label=node_label, study_accession=study_name)
    )

    output_file_path = os.path.join(
        output_directory, f"{study_name}_{node_label}_output.csv"
    )

    with open(output_file_path, "w", newline="") as csvfile:
        csv_writer = csv.writer(csvfile)

        # Write header
        header = result.keys()
        csv_writer.writerow(header)

        # Write data rows
        for record in result:
            csv_writer.writerow(record.values())
    # garbage collect
    gc.collect()
    return None


# def export_to_csv_per_node_per_study_dcc(tx, study_name, node_label, query_str, output_dir):
#     logger = get_run_logger()
#     query = query_str.format(study_accession=study_name, node_label=node_label)
#     result = list(tx.run(query))

#     # DEBUG: Note query being run
#     logger.info(f"Running query: {query}")

#     # DEBUG: Print available keys from first record
#     if result:
#         logger.info(f"Available keys: {result[0].keys()}")
#     else:
#         logger.info(f"No results returned for {node_label}/{study_name}")
#         return

#     output_filename = os.path.join(output_dir, f"{study_name}_{node_label}.csv")
#     with open(output_filename, "w", newline="") as csvfile:
#         csv_writer = csv.writer(csvfile)
#         csv_writer.writerow([
#             "startNodeId",
#             "startNodeLabels",
#             "startNodePropertyName",
#             "startNodePropertyValue",
#             "linkedNodeId",
#             "linkedNodeLabels",
#             "study_id",
#         ])
#         for record in result:
#             props = record["startNodeProperties"] or {}
#             for prop_name, prop_value in props.items():
#                 csv_writer.writerow([
#                     record["startNodeId"],
#                     record["startNodeLabels"],
#                     prop_name,
#                     prop_value,
#                     record["linkedNodeId"],
#                     record["linkedNodeLabels"],
#                     record["study_id"],
#                 ])
#     logger.info(f"Exported {len(result)} records for {node_label}/{study_name}")


def format_prop_value(value):
    """Convert property values to strings, joining lists with semicolons"""
    if value is None:
        return ""
    elif isinstance(value, list):
        return ";".join(str(v) for v in value)
    else:
        return str(value)


def export_to_csv_per_node_per_study_dcc(
    tx, study_name, node_label, query_str, output_dir
):
    logger = get_run_logger()
    query = query_str.format(study_accession=study_name, node_label=node_label)
    result = list(tx.run(query))

    if not result:
        logger.info(
            f"No records found for {node_label}/{study_name}, skipping file creation"
        )
        return

    output_filename = os.path.join(output_dir, f"{study_name}_{node_label}.csv")
    with open(output_filename, "w", newline="") as csvfile:
        csv_writer = csv.writer(csvfile)
        csv_writer.writerow(
            [
                "startNodeId",
                "startNodeLabels",
                "startNodePropertyName",
                "startNodePropertyValue",
                "linkedNodeId",
                "linkedNodeLabels",
                "study_id",
            ]
        )
        for record in result:
            keys = record.keys()
            props = record["startNodeProperties"] or {}
            linked_node_id = record["linkedNodeId"] if "linkedNodeId" in keys else None
            linked_node_labels = (
                record["linkedNodeLabels"] if "linkedNodeLabels" in keys else None
            )

            # Verify linkedNodeId is a GUID (string) and not an internal integer ID
            if linked_node_id is not None and not isinstance(linked_node_id, str):
                logger.warning(
                    f"linkedNodeId is not a string for {node_label}/{study_name}: {linked_node_id} ({type(linked_node_id)}), converting to string"
                )
                linked_node_id = str(linked_node_id)

            for prop_name, prop_value in props.items():
                csv_writer.writerow(
                    [
                        record["startNodeId"],
                        record["startNodeLabels"],
                        prop_name,
                        format_prop_value(prop_value),
                        linked_node_id,
                        linked_node_labels,
                        record["study_id"],
                    ]
                )
    logger.info(f"Exported {len(result)} records for {node_label}/{study_name}")


def export_uniq_values_node_property(
    tx, node: str, property: str, cypher_query: str, output_directory: str
) -> None:
    """Export query results of unique value of a property of a node from DB into a csv file"""
    # run the cypher query with node name and property name
    result = tx.run(cypher_query.format(node=node, property=property))
    output_file_path = os.path.join(output_directory, f"{node}_{property}_output.csv")
    with open(output_file_path, "w", newline="") as csvfile:
        csv_writer = csv.writer(csvfile)

        # Write header
        header = result.keys()
        csv_writer.writerow(header)

        # Write data rows
        for record in result:
            csv_writer.writerow(record.values())
    return None


@task(name="Pull node data", task_run_name="pull_node_data_{node_label}")
def pull_data_per_node(
    driver,
    data_to_csv,
    node_label: str,
    query_str: str,
    output_dir: str,
    study_id_list: Union[list[str], None] = None,
) -> None:
    """Exports DB data by a given node. If study_id_list is provided, only pulls data for those studies."""
    session = driver.session()
    try:
        if study_id_list and node_label == "study":
            cypher = (
                f"MATCH (startNode:study) WHERE startNode.study_id IN {study_id_list} "
                "WITH startNode, properties(startNode) AS props "
                "UNWIND keys(props) AS propertyName "
                "RETURN startNode.id AS startNodeId, "
                "labels(startNode) AS startNodeLabels, "
                "propertyName AS startNodePropertyName, "
                "startNode[propertyName] AS startNodePropertyValue, "
                "startNode.study_id as study_id  "
            )
            session.execute_read(data_to_csv, node_label, cypher, output_dir)
        else:
            session.execute_read(
                data_to_csv,
                node_label,
                query_str.format(node_label=node_label),
                output_dir,
            )
    except:
        traceback.print_exc()
        raise
    finally:
        session.close()
    return None


@task(
    name="Pull node data per study",
    task_run_name="pull_node_data_{node_label}_{study_name}",
    cache_policy=NO_CACHE,
    tags=["pull-db-tag"],
    retries=3,
    retry_delay_seconds=[10, 30, 60],  # exponential backoff
)
def pull_data_per_node_per_study(
    driver,
    data_to_csv,
    study_name: str,
    node_label: str,
    query_str: str,
    output_dir: str,
) -> None:
    """Exports DB data by a given node and a given study"""
    with driver.session() as session:
        try:
            session.execute_read(
                data_to_csv,
                study_name,
                node_label,
                query_str,
                output_dir,
            )
        except TransactionError as e:
            logger = get_run_logger()
            logger.warning(
                f"Transaction timeout for {node_label}/{study_name}, will retry. Error: {e}"
            )
            raise  # re-raise so Prefect retries the task
        except Exception:
            traceback.print_exc()
            raise
    return None


@task(
    name="Pull unique value of property from a node",
    task_run_name="pull_uniqvalue_{node}_{property}",
)
def pull_uniqvalue_node_property(
    driver, data_to_csv, node: str, property: str, query_str: str, output_dir: str
) -> None:
    """Export unqiue values of a property of a node"""
    session = driver.session()
    try:
        session.execute_read(data_to_csv, node, property, query_str, output_dir)
    except:
        traceback.print_exc()
        raise
    finally:
        session.close()
    return None


@flow(log_prints=True)
def pull_uniqvalue_property_loop(node_property: DataFrame, driver, logger) -> str:
    """Loops through a dataframe which contains node and property names, and exports unique values from a neo4j DB"""
    cypher_phrase = Neo4jCypherQuery.node_property_uniq_value
    out_dir = "./unique_values_node_property"
    os.makedirs(out_dir, exist_ok=True)
    logger.info("Pulling unique values of ")
    for _, row in node_property.iterrows():
        node = row["node"]
        property = row["property"]
        logger.info(f"Pulling unique value of property {property} of node {node}")
        pull_uniqvalue_node_property(
            driver=driver,
            data_to_csv=export_uniq_values_node_property,
            node=node,
            property=property,
            query_str=cypher_phrase,
            output_dir=out_dir,
        )
    return out_dir


@flow(task_runner=ThreadPoolTaskRunner(max_workers=10), log_prints=True)
def pull_nodes_loop(
    study_list: list, node_list: list, driver, out_dir: str, logger
) -> None:
    """Loops through a list of node labels and pulls data from a neo4j DB"""
    cypher_phrase = Neo4jCypherQuery.main_cypher_query_per_study_node
    per_study_per_node_out_dir = os.path.join(
        os.path.dirname(out_dir), os.path.basename(out_dir) + "_per_study_per_node"
    )
    print(per_study_per_node_out_dir)
    os.makedirs(per_study_per_node_out_dir, exist_ok=True)

    study_node_pair = list(itertools.product(study_list, node_list))

    logger.info("start pulling data per node per study")

    future = pull_data_per_node_per_study.map(
        driver=driver,
        data_to_csv=export_to_csv_per_node_per_study,
        study_name=[x for x, y in study_node_pair],
        node_label=[y for x, y in study_node_pair],
        query_str=cypher_phrase,
        output_dir=per_study_per_node_out_dir,
    )
    future.result()
    gc.collect()
    return None


@flow(task_runner=ThreadPoolTaskRunner(max_workers=3), log_prints=True)
def pull_nodes_loop_dcc(
    study_list: list, node_list: list, driver, out_dir: str, logger
) -> None:
    """Loops through a list of node labels and pulls data from a neo4j DB"""
    cypher_phrase = DBCypherQueryDCC.main_cypher_query_per_study_node
    per_study_per_node_out_dir = os.path.join(
        os.path.dirname(out_dir), os.path.basename(out_dir) + "_per_study_per_node"
    )
    print(per_study_per_node_out_dir)
    os.makedirs(per_study_per_node_out_dir, exist_ok=True)

    study_node_pair = list(itertools.product(study_list, node_list))
    logger.info("start pulling data per node per study")

    future = pull_data_per_node_per_study.map(
        driver=driver,
        data_to_csv=export_to_csv_per_node_per_study_dcc,
        study_name=[x for x, y in study_node_pair],
        node_label=[y for x, y in study_node_pair],
        query_str=cypher_phrase,
        output_dir=per_study_per_node_out_dir,
    )
    future.result()
    gc.collect()
    return None


# @flow(log_prints=True)
# def combine_node_csv_all_studies(node_list: list[str], out_dir: str):
#     """Look at csv query result files and combine the results from the same node together

#     Args:
#         folder_dir (str): folder that contains query result csv per node per study
#         node_list (list[str]): unique node list
#     """
#     # look at the out_dir and concatenate files for the same node,
#     # so each node can have one csv file
#     print("Below is the list of query results per study per node:")
#     folder_dir = os.path.join(
#         os.path.dirname(out_dir), os.path.basename(out_dir) + "_per_study_per_node"
#     )
#     print(os.listdir(folder_dir))

#     # OPTIMIZATION 1: Define columns once outside the loop to avoid recreation
#     columns_list = [
#         "startNodeId",
#         "startNodeLabels",
#         "startNodePropertyName",
#         "startNodePropertyValue",
#         "linkedNodeId",
#         "linkedNodeLabels",
#         "study_id",
#     ]

#     # OPTIMIZATION 2: Use generator instead of loading all files into memory
#     def get_node_files(folder_path, node_pattern):
#         """Generator that yields matching files without loading all paths into memory"""
#         try:
#             for filename in os.listdir(folder_path):
#                 if node_pattern in filename:
#                     yield os.path.join(folder_path, filename)
#         except OSError as e:
#             print(f"Error accessing folder {folder_path}: {e}")
#             return

#     for node_label in node_list:
#         print(get_available_space())
#         node_label_phrase = "_" + node_label + "_output.csv"

#         # OPTIMIZATION 3: Use generator for file processing
#         node_files_generator = get_node_files(folder_dir, node_label_phrase)
#         node_file_list = list(node_files_generator)  # Convert to list only for logging
#         print(f"files belongs to node {node_label}: {*node_file_list,}")

#         node_df_filename = node_label + "_output.csv"
#         node_df_dir = os.path.join(out_dir, node_df_filename)

#         first_write = True
#         processed_files = []

#         for j in node_file_list:
#             try:
#                 # OPTIMIZATION 4: Process chunks immediately and optimize dtypes
#                 chunk_count = 0
#                 for chunk in pd.read_csv(j, chunksize=100000, dtype='string'):  # Use string dtype to save memory
#                     if chunk.shape[0] == 0:
#                         continue

#                     # OPTIMIZATION 5: Check columns exist before selecting to avoid errors
#                     available_columns = [col for col in columns_list if col in chunk.columns]
#                     if not available_columns:
#                         print(f"Warning: No required columns found in {j}")
#                         continue

#                     # Select only available columns and process immediately
#                     chunk = chunk[available_columns]

#                     # Write chunk and immediately release it from memory
#                     if first_write:
#                         chunk.to_csv(node_df_dir, index=False, header=True)
#                         first_write = False
#                     else:
#                         chunk.to_csv(node_df_dir, mode="a", header=False, index=False)

#                     chunk_count += 1
#                     # OPTIMIZATION 6: Explicit memory cleanup for large datasets
#                     del chunk
#                     if chunk_count % 10 == 0:  # Garbage collect every 10 chunks
#                         gc.collect()

#                 print(f"Processed {chunk_count} chunks from {os.path.basename(j)}")
#                 processed_files.append(j)

#             except Exception as e:
#                 print(f"Error processing file {j}: {e}")
#                 raise e

#         # OPTIMIZATION 7: Delete files immediately after processing each node to free space
#         # Only delete files that were successfully processed
#         for j in processed_files:
#             try:
#                 os.remove(j)
#                 print(f"Deleted processed file: {os.path.basename(j)}")
#             except OSError as e:
#                 print(f"Warning: Could not delete {j}: {e}")

#         # OPTIMIZATION 8: Force garbage collection after each node to free memory
#         processed_files.clear()  # Clear the list
#         gc.collect()
#         print(f"Completed processing node {node_label}, memory cleaned up")

#     return None


@flow
def pull_study_node(driver, out_dir: str, study_id_list: list[str]) -> None:
    """Pulls data for study node from a neo4j DB. If study_id_list is provided, only pulls data for those studies."""
    cypher_phrase = Neo4jCypherQuery.study_cypher_query
    per_study_per_node_out_dir = os.path.join(
        os.path.dirname(out_dir), os.path.basename(out_dir) + "_per_study_per_node"
    )
    os.makedirs(per_study_per_node_out_dir, exist_ok=True)

    future = pull_data_per_node_per_study.map(
        driver=driver,
        data_to_csv=export_to_csv_per_node_per_study,
        study_name=study_id_list,
        node_label=["study"] * len(study_id_list),
        query_str=cypher_phrase,
        output_dir=per_study_per_node_out_dir,
    )
    future.result()
    gc.collect()
    return None


@flow
def pull_study_node_dcc(driver, out_dir: str, study_id_list: list[str]) -> None:
    """Pulls data for study node from a neo4j DB. If study_id_list is provided, only pulls data for those studies."""
    cypher_phrase = DBCypherQueryDCC.study_cypher_query
    per_study_per_node_out_dir = os.path.join(
        os.path.dirname(out_dir), os.path.basename(out_dir) + "_per_study_per_node"
    )
    os.makedirs(per_study_per_node_out_dir, exist_ok=True)

    future = pull_data_per_node_per_study.map(
        driver=driver,
        data_to_csv=export_to_csv_per_node_per_study_dcc,
        study_name=study_id_list,
        node_label=["study"] * len(study_id_list),
        query_str=cypher_phrase,
        output_dir=per_study_per_node_out_dir,
    )
    future.result()
    gc.collect()
    return None


@task(
    cache_policy=NO_CACHE,
    name="Pull unique nodes from neo4j DB",
)
def pull_uniq_nodes(driver) -> List:
    """Return a list of nodes in the neo4j DB"""
    session = driver.session()
    try:
        unique_nodes_response = session.run(Neo4jCypherQuery.unique_nodes_query)
        unique_nodes = [record["uniqueNodes"][0] for record in unique_nodes_response]
    except:
        traceback.print_exc()
        raise
    finally:
        session.close()
    return unique_nodes


@task(
    cache_policy=NO_CACHE,
    name="Pull unique study ids from neo4j DB",
)
def pull_uniq_studies(driver) -> List:
    """Return a list of studies in DB"""
    session = driver.session()
    try:
        study_list_response = session.run(Neo4jCypherQuery.study_list_cypher_query)
        study_list = [record["study_id"] for record in study_list_response]
    except:
        traceback.print_exc()
        raise
    finally:
        session.close()
    return study_list


def export_node_counts_a_study(tx, study_id: str, output_dir: str) -> None:
    """Returns a csv which contains counts of entries of every node of a study"""
    logger = get_run_logger()
    logger.info(f"Exporting node counts for study {study_id}")

    # Step 1: Get distinct labels first
    label_query = f"""
    MATCH (study:study {{study_id: "{study_id}"}})-[*1..6]-(node)
    UNWIND labels(node) AS label
    RETURN DISTINCT label
    """
    labels = [record["label"] for record in tx.run(label_query)]
    logger.info(f"Found {len(labels)} labels for study {study_id}: {labels}")

    output_filename = os.path.join(output_dir, f"{study_id}_nodes_entry_counts.csv")
    with open(output_filename, "w", newline="") as csvfile:
        csv_writer = csv.writer(csvfile)
        csv_writer.writerow(["study_id", "node", "DB_count"])

        # Step 2: Count one label at a time to avoid memory explosion
        for label in labels:
            count_query = f"""
            MATCH (study:study {{study_id: "{study_id}"}})-[*1..6]-(node:{label})
            RETURN "{label}" AS NodeLabel, COUNT(DISTINCT node) AS NodeCount
            """
            try:
                result = list(tx.run(count_query))
                for record in result:
                    csv_writer.writerow(
                        [study_id, record["NodeLabel"], record["NodeCount"]]
                    )
            except Exception as e:
                logger.warning(
                    f"Failed to count label '{label}' for study {study_id}: {e}"
                )
                csv_writer.writerow([study_id, label, "ERROR"])
            time.sleep(0.1)

    return None


@task(
    name="Pull counts per node a study",
    task_run_name="pull_counts_per_node_study_{study_id}",
    cache_policy=NO_CACHE,
    retries=3,
    retry_delay_seconds=10,
)
def pull_all_nodes_a_study(
    driver, export_to_csv, study_id: str, output_dir: str
) -> None:
    """Executes export_node_count_a_study"""
    with driver.session() as session:
        try:
            session.execute_read(export_to_csv, study_id, output_dir)
        except Exception:
            traceback.print_exc()
            raise
    return None


def export_node_ids_a_study(tx, study_id: str, node: str, output_dir: str) -> None:
    """Writes a csv which contains ids of all entries of a node of a study

    Example content of csv file:
    study_id, node, id
    phs000123, publication, 3f048a5b-9594-5c11-b573-61afa00c2e7c
    """
    cypher_query = Neo4jCypherQuery.node_id_cypher_query_query.format(
        study_id=study_id, node=node
    )
    # run the cypher query with specified study and node
    result = tx.run(cypher_query)
    db_id_list = [record["id"] for record in result]
    # print(f"study {study_id} node {node} has ids: {*db_id_list,}")
    study_node_id_df = pd.DataFrame(columns=["study_id", "node", "id"])
    if len(db_id_list) == 0:
        study_node_id_df["id"] = [pd.NA]
    else:
        study_node_id_df["id"] = db_id_list
    study_node_id_df["study_id"] = study_id
    study_node_id_df["node"] = node
    output_filepath = os.path.join(output_dir, f"{study_id}_{node}_id_list.csv")
    study_node_id_df.to_csv(output_filepath, index=False)

    return None


def export_node_ids_a_study_dcc(tx, study_id: str, node: str, output_dir: str) -> None:
    cypher_query = DBCypherQueryDCC.node_id_cypher_query_query.format(
        study_id=study_id, node=node
    )
    result = tx.run(cypher_query)
    db_guid_list = [record["id"] for record in result]  # query alias is still "id"

    study_node_id_df = pd.DataFrame(columns=["study_id", "node", "guid"])
    if len(db_guid_list) == 0:
        study_node_id_df["guid"] = [pd.NA]
    else:
        study_node_id_df["guid"] = db_guid_list
    study_node_id_df["study_id"] = study_id
    study_node_id_df["node"] = node

    output_filepath = os.path.join(output_dir, f"{study_id}_{node}_id_list.csv")
    study_node_id_df.to_csv(output_filepath, index=False)
    return None


@task(
    name="Pull ids a node a study",
    task_run_name="pull_ids_{node}_{study_id}",
    tags=["db-query-tag"],
    cache_policy=NO_CACHE,
)
def pull_ids_node_study(
    driver, export_ids_csv, study_id: str, node: str, output_dir: str
) -> None:
    """Executes export_node_ids_a_study"""
    session = driver.session()
    try:
        session.execute_read(export_ids_csv, study_id, node, output_dir)
    except:
        traceback.print_exc()
        raise
    finally:
        session.close()
    return None


@task
def parse_tsv_files(filelist: list) -> DataFrame:
    """Loops through all ingested tsv files downloaded from bucket
    and returns dataframe with columns of ["study_id","node","tsv_count","tsv_id"]
    """
    return_df = pd.DataFrame(columns=["study_id", "node", "tsv_count", "tsv_id"])
    for file in filelist:
        tsv_df = pd.read_csv(file, sep="\t", low_memory=False)
        tsv_study_id = os.path.basename(file)[:9]
        tsv_node = tsv_df["type"].unique().tolist()[0]
        tsv_id_list = tsv_df["id"].tolist()
        tsv_id_count = tsv_df.shape[0]
        tsv_df_info = pd.DataFrame(
            {
                "study_id": [tsv_study_id],
                "node": [tsv_node],
                "tsv_count": [tsv_id_count],
                "tsv_id": [tsv_id_list],
            }
        )
        return_df = pd.concat([return_df, tsv_df_info], ignore_index=True)
    # filter out any node ==  "study"
    return_df = return_df[return_df["node"] != "study"].reset_index(drop=True)
    return return_df


@task
def parse_tsv_files_dcc(filelist: list) -> DataFrame:
    """Loops through all ingested tsv files downloaded from bucket
    and returns dataframe with columns of ["study_id","node","tsv_count","tsv_id"]
    """
    return_df = pd.DataFrame(columns=["study_id", "node", "tsv_count", "tsv_id"])
    for file in filelist:
        tsv_df = pd.read_csv(file, sep="\t", low_memory=False)
        tsv_study_id = os.path.basename(file)[:9]
        tsv_node = tsv_df["type"].unique().tolist()[0]
        tsv_id_list = tsv_df["guid"].tolist()
        tsv_id_count = tsv_df.shape[0]
        tsv_df_info = pd.DataFrame(
            {
                "study_id": [tsv_study_id],
                "node": [tsv_node],
                "tsv_count": [tsv_id_count],
                "tsv_id": [tsv_id_list],
            }
        )
        return_df = pd.concat([return_df, tsv_df_info], ignore_index=True)
    # filter out any node ==  "study"
    return_df = return_df[return_df["node"] != "study"].reset_index(drop=True)
    return return_df


@task
def compare_id_input_db(
    db_id_pulled_dict: dict, parsed_tsv_file_df: DataFrame
) -> DataFrame:
    logger = get_run_logger()
    comparison_df = parsed_tsv_file_df
    comparison_df["count_check"] = np.nan
    comparison_df["id_check"] = np.nan
    comparison_df["db_missing_id"] = np.nan
    for i in range(comparison_df.shape[0]):
        i_study_id = comparison_df.loc[i, "study_id"]
        i_node = comparison_df.loc[i, "node"]
        i_node_id = comparison_df.loc[i, "tsv_id"]
        i_node_id_count = comparison_df.loc[i, "tsv_count"]
        db_node_id_count = len(db_id_pulled_dict[i_study_id][i_node])
        db_node_id = db_id_pulled_dict[i_study_id][i_node]
        if i_node_id_count == db_node_id_count:
            comparison_df.loc[i, "count_check"] = "Equal"
        else:
            comparison_df.loc[i, "count_check"] = "Unequal"
            logger.warning(
                f"Study {i_study_id} node {i_node} ingestion file contains different number of entries compared to neo4j DB"
            )
        db_missing_ids = [i for i in i_node_id if i not in db_node_id]
        if len(db_missing_ids) > 0:
            comparison_df.loc[i, "db_missing_id"] = ";".join(db_missing_ids)
            comparison_df.loc[i, "id_check"] = "Fail"
            logger.error(
                f"Study {i_study_id} node {i_node} ingestion has ids not found in neo4j DB: {*db_missing_ids,}"
            )
        else:
            comparison_df.loc[i, "id_check"] = "Pass"
            logger.info(
                f"Study {i_study_id} node {i_node} ingestion has all ids found in neo4j DB"
            )
    return comparison_df


@task
def compare_id_input_db_dcc(
    db_id_pulled_dict: dict, parsed_tsv_file_df: DataFrame
) -> DataFrame:
    logger = get_run_logger()
    comparison_df = parsed_tsv_file_df
    comparison_df["count_check"] = np.nan
    comparison_df["id_check"] = np.nan
    comparison_df["db_missing_guid"] = np.nan  # <-- renamed column
    for i in range(comparison_df.shape[0]):
        i_study_id = comparison_df.loc[i, "study_id"]
        i_node = comparison_df.loc[i, "node"]
        i_node_guid = comparison_df.loc[i, "tsv_id"]  # still tsv_id in parsed df
        i_node_guid_count = comparison_df.loc[i, "tsv_count"]
        db_node_guid_count = len(set(db_id_pulled_dict[i_study_id][i_node]))
        db_node_guid = db_id_pulled_dict[i_study_id][i_node]
        if i_node_guid_count == db_node_guid_count:
            comparison_df.loc[i, "count_check"] = "Equal"
        else:
            comparison_df.loc[i, "count_check"] = "Unequal"
            logger.warning(
                f"Study {i_study_id} node {i_node} ingestion file contains "
                f"different number of entries compared to DB"
            )
        db_missing_guids = [g for g in i_node_guid if g not in db_node_guid]
        if len(db_missing_guids) > 0:
            comparison_df.loc[i, "db_missing_guid"] = ";".join(db_missing_guids)
            comparison_df.loc[i, "id_check"] = "Fail"
            logger.error(
                f"Study {i_study_id} node {i_node} ingestion has guids not "
                f"found in DB: {*db_missing_guids,}"
            )
        else:
            comparison_df.loc[i, "id_check"] = "Pass"
            logger.info(
                f"Study {i_study_id} node {i_node} ingestion has all guids "
                f"found in DB"
            )
    return comparison_df


@flow(task_runner=ThreadPoolTaskRunner(max_workers=10), log_prints=True)
def pull_node_ids_all_studies_write(
    driver, studies_dataframe: DataFrame, logger
) -> str:
    """Returns a temp folder that contains files of ids for each node each study"""
    # create a temp folder
    temp_folder_name = "db_ids_all_node_all_studies"
    os.mkdir(temp_folder_name)

    print(f"ingested studies dataframe has rows: {studies_dataframe.shape[0]}")
    print(f"ingested studies dataframe size: {studies_dataframe.size}")
    logger.info(
        f"ingested studies dataframe has rows of {studies_dataframe.shape[0]} and size of {studies_dataframe.size}"
    )
    study_id_list = studies_dataframe["study_id"].tolist()
    study_id_chunks = list_to_chunks(study_id_list, 50)
    node_list = studies_dataframe["node"].tolist()
    node_chunks = list_to_chunks(node_list, 50)
    for i in range(len(node_chunks)):
        # print(f"study_id_list: {*study_id_chunks[i],}")
        # print(f"node_list: {*node_chunks[i],}")
        future = pull_ids_node_study.map(
            driver,
            export_node_ids_a_study,
            study_id_chunks[i],
            node_chunks[i],
            temp_folder_name,
        )
        future.result()

    return temp_folder_name


@flow(task_runner=ThreadPoolTaskRunner(max_workers=10), log_prints=True)
def pull_node_ids_all_studies_write_dcc(
    driver, studies_dataframe: DataFrame, logger
) -> str:
    """Returns a temp folder containing guid-based id files for each node and study.
    Uses the DCC cypher query variant that returns node.guid instead of node.id.
    """
    temp_folder_name = "db_ids_all_node_all_studies"
    os.mkdir(temp_folder_name)

    logger.info(
        f"ingested studies dataframe has rows of {studies_dataframe.shape[0]} "
        f"and size of {studies_dataframe.size}"
    )

    study_id_list = studies_dataframe["study_id"].tolist()
    study_id_chunks = list_to_chunks(study_id_list, 50)
    node_list = studies_dataframe["node"].tolist()
    node_chunks = list_to_chunks(node_list, 50)

    for i in range(len(node_chunks)):
        future = pull_ids_node_study.map(
            driver,
            export_node_ids_a_study_dcc,  # <-- DCC variant
            study_id_chunks[i],
            node_chunks[i],
            temp_folder_name,
        )
        future.result()

    return temp_folder_name


@flow(log_prints=True)
def pull_node_ids_all_studies(driver, studies_dataframe: DataFrame, logger) -> Dict:
    """Returns a dictionary of db id list using study id and node name

    The function takes dataframe which contains columns of study_id and node as input.
    It loops each row, and pulls id list of a node in one study.
    """
    csv_folder = pull_node_ids_all_studies_write(
        driver=driver, studies_dataframe=studies_dataframe, logger=logger
    )
    ids_dict = {}
    csv_list = os.listdir(csv_folder)
    for file in csv_list:
        file_path = os.path.join(csv_folder, file)
        file_df = pd.read_csv(file_path, header=0)
        file_study = file_df["study_id"].unique().tolist()[0]
        if file_study not in ids_dict.keys():
            ids_dict[file_study] = {}
        else:
            pass
        file_node = file_df["node"].unique().tolist()[0]
        ids_dict[file_study][file_node] = file_df["id"].dropna().tolist()
    return ids_dict


@flow(log_prints=True)
def pull_node_ids_all_studies_dcc(driver, studies_dataframe: DataFrame, logger) -> Dict:
    csv_folder = pull_node_ids_all_studies_write_dcc(
        driver=driver, studies_dataframe=studies_dataframe, logger=logger
    )
    ids_dict = {}
    for file in os.listdir(csv_folder):
        file_path = os.path.join(csv_folder, file)
        file_df = pd.read_csv(file_path, header=0)
        file_study = file_df["study_id"].unique().tolist()[0]
        if file_study not in ids_dict:
            ids_dict[file_study] = {}
        file_node = file_df["node"].unique().tolist()[0]
        ids_dict[file_study][file_node] = file_df["guid"].dropna().tolist()  # <-- guid
    return ids_dict


@flow(
    task_runner=ThreadPoolTaskRunner(max_workers=3), log_prints=True
)  # reduce from 10 to 3
def pull_studies_loop_write(driver, study_list: list, logger) -> DataFrame:
    """Returns temp folder which contains counts all nodes(except study node)
    of all studies in a DB
    """
    temp_folder_name = f"db_node_entry_counts_all_studies_{random.choice(range(1000))}"
    os.mkdir(temp_folder_name)
    logger.info("Start pulling entry counts per node per study")
    logger.info(f"Pulling entry counts per node for study list {*study_list,}")

    future = pull_all_nodes_a_study.map(
        driver=driver,
        export_to_csv=export_node_counts_a_study,
        study_id=study_list,
        output_dir=temp_folder_name,
    )
    future.result()

    return temp_folder_name


@flow
def pull_studies_loop(driver, study_list: list, logger) -> DataFrame:
    """Return a dataframe contains entry counts per node of all studies in DB"""
    csv_folder = pull_studies_loop_write(
        driver=driver, study_list=study_list, logger=logger
    )
    csv_filelist = os.listdir(csv_folder)
    count_df = pd.DataFrame(columns=["study_id", "node", "DB_count"])
    for file in csv_filelist:
        file_path = os.path.join(csv_folder, file)
        file_df = pd.read_csv(file_path, header=0)
        count_df = pd.concat([count_df, file_df], ignore_index=True)
    return count_df


@flow
def counts_DB_all_nodes_all_studies(
    uri_parameter: str, username_parameter: str, password_parameter: str
) -> Dict:
    logger = get_run_logger()

    logger.info("Getting uri, username and password parameter from AWS")
    # get uri, username, and password value
    uri, username, password = cypher_query_parameters(
        uri_parameter=uri_parameter,
        username_parameter=username_parameter,
        password_parameter=password_parameter,
        logger=logger,
    )

    # driver instance
    logger.info("Creating GraphDatabase driver using uri, username, and password")
    driver = GraphDatabase.driver(uri, auth=(username, password))

    # fetch all unique studies
    study_list = pull_uniq_studies(driver=driver)
    logger.info(f"Unique study list in DB: {*study_list,}")

    # Loop through each study and fetch counts of all nodes per study
    studies_dataframe = pull_studies_loop(
        driver=driver, study_list=study_list, logger=logger
    )

    driver.close()

    return studies_dataframe


@flow
def counts_DB_all_nodes_all_studies_w_secrets(driver) -> Dict:
    logger = get_run_logger()

    logger.info("Using provided GraphDatabase driver")

    # fetch all unique studies
    study_list = pull_uniq_studies(driver=driver)
    logger.info(f"Unique study list in DB: {*study_list,}")

    # Loop through each study and fetch counts of all nodes per study
    studies_dataframe = pull_studies_loop(
        driver=driver, study_list=study_list, logger=logger
    )

    driver.close()

    return studies_dataframe


@flow(log_prints=True)
def validate_DB_with_input_tsvs(
    uri_parameter: str,
    username_parameter: str,
    password_parameter: str,
    tsv_folder: str,
    studies_dataframe: DataFrame,
) -> DataFrame:
    logger = get_run_logger()

    logger.info("Getting uri, username and password parameter from AWS")
    # get uri, username, and password value
    uri, username, password = cypher_query_parameters(
        uri_parameter=uri_parameter,
        username_parameter=username_parameter,
        password_parameter=password_parameter,
        logger=logger,
    )

    # driver instance
    logger.info("Creating GraphDatabase driver using uri, username, and password")
    driver = GraphDatabase.driver(uri, auth=(username, password))

    # read trhough tsv folder and extrac study_id, node, id_count,
    # and id list from each file
    tsv_files = list_type_files(file_dir=tsv_folder, file_type=".tsv")
    ingested_studies_dataframe = parse_tsv_files(tsv_files)

    logger.info("pulled all ids based off the nodes and studies from tsv provided")
    db_id_list_all_studies = pull_node_ids_all_studies(
        driver=driver,
        studies_dataframe=ingested_studies_dataframe[["study_id", "node"]],
        logger=logger,
    )

    logger.info("Start comparing db pulled id with ids in tsv files")
    comparison_df = compare_id_input_db(
        db_id_pulled_dict=db_id_list_all_studies,
        parsed_tsv_file_df=ingested_studies_dataframe,
    )

    merged_summary_table = pd.merge(
        studies_dataframe, comparison_df, on=["study_id", "node"], how="outer"
    )
    merged_summary_table.drop(columns=["tsv_id"], inplace=True)

    # sort the df order based on study id and node
    merged_summary_table = merged_summary_table.sort_values(
        by=["study_id", "node"], ascending=True
    )
    # close driver
    driver.close()
    return merged_summary_table


@flow(log_prints=True)
def validate_DB_with_input_tsvs_w_secrets(
    driver,
    tsv_folder: str,
    studies_dataframe: DataFrame,
) -> DataFrame:
    logger = get_run_logger()
    logger.info("Using provided GraphDatabase driver")

    tsv_files = list_type_files(file_dir=tsv_folder, file_type=".tsv")
    ingested_studies_dataframe = parse_tsv_files_dcc(tsv_files)  # reads guid column

    logger.info("Pulling all guids based on nodes and studies from tsv provided")
    db_id_list_all_studies = pull_node_ids_all_studies_dcc(  # <-- DCC variant
        driver=driver,
        studies_dataframe=ingested_studies_dataframe[["study_id", "node"]],
        logger=logger,
    )

    logger.info("Start comparing db pulled guids with guids in tsv files")
    comparison_df = compare_id_input_db_dcc(
        db_id_pulled_dict=db_id_list_all_studies,
        parsed_tsv_file_df=ingested_studies_dataframe,
    )

    merged_summary_table = pd.merge(
        studies_dataframe, comparison_df, on=["study_id", "node"], how="outer"
    )
    merged_summary_table.drop(columns=["tsv_id"], inplace=True)
    merged_summary_table = merged_summary_table.sort_values(
        by=["study_id", "node"], ascending=True
    )
    return merged_summary_table


def validate_df_to_count_summary(validate_df: DataFrame) -> DataFrame:
    count_summary_df = (
        validate_df.groupby(["study_id", "count_check"])["node"]
        .agg("count")
        .reset_index()
        .rename(
            columns={
                "study_id": "Study ID",
                "count_check": "Entries Count Check",
                "node": "Node Count",
            }
        )
    )
    return count_summary_df


def validate_df_to_id_summary(validate_df: DataFrame) -> DataFrame:
    id_summary_df = (
        validate_df.groupby(["study_id", "id_check"])["node"]
        .agg("count")
        .reset_index()
        .rename(
            columns={
                "study_id": "Study ID",
                "id_check": "Entries ID Check",
                "node": "Node Count",
            }
        )
    )
    return id_summary_df


@task
def db_validation_md(
    count_summary_df: DataFrame, id_summary_df: DataFrame, runner=str
) -> None:
    count_df_str = count_summary_df.to_markdown(tablefmt="pipe", index=False)
    id_df_str = id_summary_df.to_markdown(tablefmt="pipe", index=False)
    markdown_report = f"""# DB Validation Summary

## Entry Count Validation Summary

{count_df_str}

## Entry ID Validation Summary

{id_df_str}

"""
    create_markdown_artifact(
        key=f"db-validation-report-{runner.lower().replace('_','-').replace(' ','-').replace('.','-').replace('/','-')}",
        markdown=markdown_report,
        description=f"DB validation Report for {runner}",
    )
    return None


@flow
def query_db_to_csv(
    output_dir: str,
    db_uri: str,
    db_username: str,
    db_password: str,
    study_id_list: Union[list[str], None] = None,
) -> str:
    """It export one csv file for each unique node.
    Each csv file (per node) contains all the info of the node across all studies
    in DB
    """
    logger = get_run_logger()
    logger.info(
        f"Creating folder {output_dir} if not exists for writing data pulled from Neo4j DB"
    )
    # create the output dir if not exist
    os.makedirs(output_dir, exist_ok=True)

    # logger.info("Getting uri, username and password parameter from AWS")
    ## get uri, username, and password value
    # uri, username, password = cypher_query_parameters(
    #    uri_parameter=uri_parameter,
    #    username_parameter=username_parameter,
    #    password_parameter=password_parameter,
    #    logger=logger,
    # )

    # driver instance
    logger.info("Creating GraphDatabase driver using uri, username, and password")
    driver = GraphDatabase.driver(db_uri, auth=(db_username, db_password))

    # fetch unique nodes and unique studies
    logger.info("Fetching all unique nodes in DB")
    unique_nodes = pull_uniq_nodes(driver=driver)
    logger.info("Fetching all unique studies in DB")
    if study_id_list:
        unique_studies = study_id_list
    else:
        unique_studies = pull_uniq_studies(driver=driver)
    print(f"unique_studies: {unique_studies}")
    logger.info(f"Nodes list: {*unique_nodes,}")
    logger.info(f"Studies list: {*unique_studies,}")

    # Iterate through each unique node and export data
    logger.info("Pulling data by each node")

    # pull all the nodes for each study
    pull_nodes_loop(
        study_list=unique_studies,
        node_list=unique_nodes,
        driver=driver,
        out_dir=output_dir,
        logger=logger,
    )
    # # combine step will delete per study per node csv files, which saves space
    # combine_node_csv_all_studies(out_dir=output_dir, node_list=unique_nodes)

    # Obtain study node data
    logger.info("Pulling data from study node")
    pull_study_node(driver=driver, out_dir=output_dir, study_id_list=unique_studies)

    # close the driver
    logger.info("Closing GraphDatabase driver")
    driver.close()

    # the output dir that contians per study per node csv
    output_dir_per_study_per_node = os.path.join(
        os.path.dirname(output_dir),
        os.path.basename(output_dir) + "_per_study_per_node",
    )

    return output_dir_per_study_per_node


def list_type_files(file_dir: str, file_type: str) -> list:
    """Returns a list of matched file paths under a folder path"""
    file_list = os.listdir(file_dir)
    matched_files = [
        os.path.join(file_dir, file) for file in file_list if file.endswith(file_type)
    ]
    if len(matched_files) == 0:
        raise ValueError(
            f"No matched {file_type} files were found under folder {file_dir}"
        )
    else:
        pass
    return matched_files


def pivot_long_df_wide_clean(file_path: str) -> DataFrame:
    """Pivot the long df to wider df
    It also removes quotes from column names and value
    """
    df_long = pd.read_csv(file_path)

    # Pivot the DataFrame to wide format
    df_wide = df_long.pivot(
        index="startNodeId",
        columns="startNodePropertyName",
        values="startNodePropertyValue",
    ).reset_index()

    df_wide = df_wide.merge(
        df_long[["startNodeId", "startNodeLabels"]].drop_duplicates(), on="startNodeId"
    )

    if "['study']" not in df_long["startNodeLabels"].unique().tolist():
        # Preserve relational columns by merging with the original DataFrame
        df_wide = df_wide.merge(
            df_long[["startNodeId", "linkedNodeId"]].drop_duplicates(), on="startNodeId"
        )
        df_wide = df_wide.merge(
            df_long[["startNodeId", "linkedNodeLabels"]].drop_duplicates(),
            on="startNodeId",
        )
        df_wide = df_wide.merge(
            df_long[["startNodeId", "study_id"]].drop_duplicates(),
            on="startNodeId",
        )

        df_wide["linkedNodeLabels"] = df_wide["linkedNodeLabels"].str.strip("['")
        df_wide["linkedNodeLabels"] = df_wide["linkedNodeLabels"].str.strip("']")

    else:
        pass

    # remove quotes from column names.
    # remove quotes and brackets from str value
    df_wide.columns = df_wide.columns.str.strip('"')
    df_wide.columns = df_wide.columns.str.strip("'")

    # Only fix the node label and nothing else.
    df_wide["startNodeLabels"] = df_wide["startNodeLabels"].str.strip("['")
    df_wide["startNodeLabels"] = df_wide["startNodeLabels"].str.strip("']")

    # removed as it was affecting acl property.
    # df_wide = df_wide.applymap(lambda x: x.strip("[") if isinstance(x, str) else x)
    # df_wide = df_wide.applymap(lambda x: x.strip("]") if isinstance(x, str) else x)
    # df_wide = df_wide.applymap(lambda x: x.strip('"') if isinstance(x, str) else x)
    # df_wide = df_wide.applymap(lambda x: x.strip("'") if isinstance(x, str) else x)

    # remove few columns
    df_wide["type"] = df_wide["startNodeLabels"]
    df_wide.drop(["startNodeId", "created", "startNodeLabels"], axis=1, inplace=True)
    # if uuid column exists, drop it
    if "uuid" in df_wide.columns:
        df_wide.drop(columns=["uuid"], inplace=True)
    else:
        pass
    # if updated column exists, drop it
    if "updated" in df_wide.columns:
        df_wide.drop(columns=["updated"], inplace=True)
    else:
        pass
    return df_wide


def wide_df_setup_link(df_wide: DataFrame) -> DataFrame:
    """Setup links in wide df"""
    print("setup links in wide df")
    if "study" not in df_wide["type"].unique().tolist():
        df_wide["linkedNodeLabels"] = df_wide["linkedNodeLabels"] + ".id"

        # Add [node].id columns
        df_wide_links = df_wide.pivot(
            index="id", columns="linkedNodeLabels", values="linkedNodeId"
        ).reset_index()

        # Add linkages back into data frame and drop extra columns
        df_wide_links = df_wide_links.merge(df_wide.drop_duplicates(), on="id")
        df_wide_links = df_wide_links.drop(["linkedNodeId", "linkedNodeLabels"], axis=1)
        df_wide = df_wide_links

        # below should only work for non study nodes

        df_wide["study"] = df_wide["study_id"]
        df_wide.drop(columns=["study_id"], inplace=True)

    else:
        # this is only for study node
        df_wide["study"] = df_wide["study_id"]

    return df_wide


def write_wider_df_all(wider_df: DataFrame, output_dir: str, logger) -> None:
    """writes tsv files per study per node to a study folder under output_dir"""
    # get node label
    node_label = wider_df["type"].unique().tolist()[0]

    # export folder
    os.makedirs(output_dir, exist_ok=True)

    # there should only be one study value in the wider_df
    study = wider_df["study"].unique().tolist()[0]
    logger.info(f"Writing node {node_label} tsv files for study {study}")
    wider_df.drop(columns=["study"], inplace=True)
    # create the output directory if not exist
    study_folder = os.path.join(output_dir, study)
    os.makedirs(study_folder, exist_ok=True)
    # node_study_tsv filename
    node_study_tsv_filename = study + "_" + node_label + ".tsv"
    wider_df.to_csv(
        os.path.join(study_folder, node_study_tsv_filename),
        sep="\t",
        index=False,
    )
    return None


@flow
def convert_csv_to_tsv(db_pulled_outdir: str, output_dir: str) -> None:
    """Converts all csv exports from query_db_to_csv to tsv files per study"""
    logger = get_run_logger()
    # fetch a list of csv files under folder db_pulled_outdir
    csv_list = list_type_files(file_dir=db_pulled_outdir, file_type=".csv")

    logger.info(f"List of csv files under {db_pulled_outdir}: {*csv_list,}")

    # export folder for tsv files
    export_folder = os.path.join(output_dir, "export_" + get_date())
    os.makedirs(export_folder, exist_ok=True)
    logger.info(f"Creating the output for writing output tsv files: {export_folder} ")

    # check if a file has more than one line
    def has_contents(path):
        with open(path, "rb") as f:
            f.readline()  # skip header
            return bool(
                f.readline()
            )  # if it has another line other than header, return True

    # converts every csv into tsv if it has records
    for file_path in csv_list:
        logger.info(f"processing csv file: {file_path}")
        if has_contents(file_path):
            wider_df = pivot_long_df_wide_clean(file_path=file_path)
            wider_df = wide_df_setup_link(df_wide=wider_df)
            logger.info(f"Writing tsv files for all studies from file: {file_path}")
            write_wider_df_all(wider_df, output_dir=export_folder, logger=logger)
        else:
            logger.info(f"Skipping empty csv file: {file_path}")
            pass
    return export_folder


# Functions for stats query pipeline
@flow(log_prints=True)
def stats_pull_graph_data_study(
    uri: str, username: str, password: str, query: str, query_topic: str
):
    with GraphDatabase.driver(uri, auth=(username, password)) as driver:
        with driver.session() as session:
            # Initialize an empty list to store dataframes
            df_list = []
            # Fetch unique study_ids
            study_result = session.run(
                StatsNeo4jCypherQuery.stats_get_unique_study_query
            )
            study_info = [
                {
                    "study_id": record["study_id"],
                    "column_name": "study_name",
                    "value": record["study_name"],
                }
                for record in study_result
            ]
            df_study = pd.DataFrame(study_info)
            study_ids = [entry["study_id"] for entry in study_info]
            # Iterate through each unique study_id and fetch records
            for study_id in study_ids:
                print(study_id)
                # Format the query with the current study_id
                study_query = query.format(study_id=study_id)
                # Execute the query and fetch results
                records = session.run(study_query)
                # If data exists, convert the result to a dataframe
                if records:
                    df = pd.DataFrame(
                        [
                            {
                                "study_id": study_id,
                                "column_name": f"{record['NodeType'][0]}_{query_topic}",  # Assuming one label per node
                                "value": str(record["Value"]),
                            }
                            for record in records
                        ]
                    )
                    # Append the dataframe to the list
                    df_list.append(df)
            # Concatenate all dataframes into one
            final_df = pd.concat(df_list, ignore_index=True)
            final_df = pd.concat([final_df, df_study], axis=0, ignore_index=True)
            final_df = final_df.drop_duplicates()
    return final_df


@flow(log_prints=True)
def stats_pull_graph_data_nodes(
    uri: str, username: str, password: str, query: str, query_topic: str
):
    with GraphDatabase.driver(uri, auth=(username, password)) as driver:
        with driver.session() as session:
            # Initialize an empty list to store dataframes
            df_list = []
            # Fetch unique study_ids
            study_result = session.run(
                StatsNeo4jCypherQuery.stats_get_unique_study_query
            )
            study_info = [
                {
                    "study_id": record["study_id"],
                    "column_name": "study_name",
                    "value": record["study_name"],
                }
                for record in study_result
            ]
            df_study = pd.DataFrame(study_info)
            study_ids = [entry["study_id"] for entry in study_info]
            # Iterate through each unique study_id and fetch records
            for study_id in study_ids:
                print(study_id)
                # Get file nodes based on data base
                # Execute the query and fetch results
                node_query = StatsNeo4jCypherQuery.stats_get_study_nodes.format(
                    study_id=study_id
                )
                node_records = session.run(node_query)
                nodes = [record["NodeLabel"] for record in node_records]
                for node in nodes:
                    print(node)
                    # Format the query with the current study_id
                    node_query = query.format(study_id=study_id, node=node)
                    # Execute the query and fetch results
                    records = session.run(node_query)
                    # If data exists, convert the result to a dataframe
                    if records:
                        df = pd.DataFrame(
                            [
                                {
                                    "study_id": study_id,
                                    "column_name": f"{record['NodeType'][0]}_{query_topic}",  # Assuming one label per node
                                    "value": str(record["Value"]),
                                }
                                for record in records
                            ]
                        )
                        # Append the dataframe to the list
                    df_list.append(df)
            # Concatenate all dataframes into one
            final_df = pd.concat(df_list, ignore_index=True)
            final_df = pd.concat([final_df, df_study], axis=0, ignore_index=True)
            final_df = final_df.drop_duplicates()
    return final_df


@flow(name="Get unique values of properties", log_prints=True)
def report_unique_values_properties(
    bucket: str,
    file_path: str,
    runner: str,
    uri_parameter: str = "uri",
    username_parameter: str = "username",
    password_parameter: str = "password",
) -> None:
    """Read a file containing property names and report  unique values

    Args:
        bucket (str): bucket name
        file_path (str): file path in the bucket containing two columns(node and property)
        runner (str): unique runner name
    """
    logger = get_run_logger()
    # downlaod file
    file_dl(bucket=bucket, filename=file_path)
    filename = os.path.basename(file_path)
    logger.info(f"Downloaded file {filename}")

    # read file
    file_df = pd.read_csv(filename, sep="\t")
    logger.info(f"properties found in the file: {file_df.shape[0]}")

    logger.info("Getting uri, username and password parameter from AWS")
    # get uri, username, and password value
    uri, username, password = cypher_query_parameters(
        uri_parameter=uri_parameter,
        username_parameter=username_parameter,
        password_parameter=password_parameter,
        logger=logger,
    )

    # driver instance
    logger.info("Creating GraphDatabase driver using uri, username, and password")
    driver = GraphDatabase.driver(uri, auth=(username, password))

    logger.info("")
    # pull unique values of properties
    out_folder = pull_uniqvalue_property_loop(
        driver=driver, node_property=file_df, logger=logger
    )

    # consolidate terms
    new_folder = consolidate_uniquevalue_props(
        folder_path=out_folder, prop_file_path=filename
    )

    # upload folder to the bucket
    bucket_folder = runner + "/property_unique_terms_pull" + get_time()
    folder_ul(
        bucket=bucket, local_folder=new_folder, destination=bucket_folder, sub_folder=""
    )

    return None


@flow(name="consolidate unique values of properties")
def consolidate_uniquevalue_props(folder_path: str, prop_file_path: str):
    """Parses values if the prop is found list type. Combines file type props into a single file

    Args:
        folder_path (str): folder path containing csv
    """
    file_list = [os.path.join(folder_path, i) for i in os.listdir(folder_path)]

    # download manifest
    manifest = dl_ccdi_template()
    manifest_file = CheckCCDI(ccdi_manifest=manifest)
    model_dict = manifest_file.get_dict_df()

    node_df = pd.read_csv(prop_file_path, sep="\t")

    # consolidate prop values
    new_folder = "./uniq_terms_prop_report"
    os.makedirs(new_folder, exist_ok=True)
    for _, row in node_df.iterrows():
        row_node = row["node"]
        row_prop = row["property"]
        prop_type = model_dict.loc[
            (model_dict["Node"] == row_node) & (model_dict["Property"] == row_prop),
            "Type",
        ]
        filename = row_node + "_" + row_prop + "_output.csv"
        node_prop_file = [i for i in file_list if filename in i][0]
        node_prop_df = pd.read_csv(node_prop_file)
        node_prop_uniqvalues = node_prop_df["uniqueValues"].tolist()
        if "array" in prop_type:
            unique_term = []
            for i in node_prop_uniqvalues:
                if ";" in i:
                    i_list = i.split(";")
                    for j in i_list:
                        if j not in unique_term:
                            unique_term.append(j)
                        else:
                            pass
                else:
                    if i not in unique_term:
                        unique_term.append(i)
                    else:
                        pass
        else:
            unique_term = node_prop_uniqvalues
        new_filename = row_node + "-" + row_prop + ".tsv"
        unique_term_df = pd.DataFrame(columns=["unique_terms"])
        unique_term_df["unique_terms"] = unique_term
        new_filename_path = os.path.join(new_folder, new_filename)
        unique_term_df.to_csv(new_filename_path, index=False, sep="\t")

    # consolidate file type terms
    file_props = [
        "data_category",
        "file_type",
        "file_mapping_level",
        "library_selection",
        "library_source_material",
        "library_strategy",
        "library_source_molecule",
    ]
    tsv_filelist = [os.path.join(new_folder, i) for i in os.listdir(new_folder)]
    for h in file_props:
        print(h)
        h_filelist = [j for j in tsv_filelist if h + ".tsv" in j]
        print(f"{h} prop files: {*h_filelist,}")
        h_filename = "file_type_node-" + h + ".tsv"
        file_uniq_terms = []
        for k in h_filelist:
            k_df = pd.read_csv(k, sep="\t")
            k_term_list = k_df["unique_terms"].tolist()
            for g in k_term_list:
                if g not in file_uniq_terms:
                    file_uniq_terms.append(g)
                else:
                    pass
        file_uniq_terms_df = pd.DataFrame(columns=["unique_terms"])
        file_uniq_terms_df["unique_terms"] = file_uniq_terms
        file_uniq_terms_df.to_csv(
            os.path.join(new_folder, h_filename), sep="\t", index=False
        )

        # remove file_props files for 6 nodes
        for k in h_filelist:
            os.remove(k)

    return new_folder


@flow
def query_db_to_csv_w_secrets(
    output_dir: str,
    driver,
    study_id_list: Union[list[str], None] = None,
) -> str:
    """It export one csv file for each unique node.
    Each csv file (per node) contains all the info of the node across all studies
    in DB
    """
    logger = get_run_logger()
    logger.info(
        f"Creating folder {output_dir} if not exists for writing data pulled from DB"
    )
    # create the output dir if not exist
    os.makedirs(output_dir, exist_ok=True)

    # driver instance
    logger.info("Using provided GraphDatabase driver")

    # fetch unique nodes and unique studies
    logger.info("Fetching all unique nodes in DB")
    unique_nodes = pull_uniq_nodes(driver=driver)
    logger.info("Fetching all unique studies in DB")
    if study_id_list:
        unique_studies = study_id_list
    else:
        unique_studies = pull_uniq_studies(driver=driver)
    print(f"unique_studies: {unique_studies}")
    logger.info(f"Nodes list: {*unique_nodes,}")
    logger.info(f"Studies list: {*unique_studies,}")

    # Iterate through each unique node and export data
    logger.info("Pulling data by each node")

    # pull all the nodes for each study
    pull_nodes_loop_dcc(
        study_list=unique_studies,
        node_list=unique_nodes,
        driver=driver,
        out_dir=output_dir,
        logger=logger,
    )
    # # combine step will delete per study per node csv files, which saves space
    # combine_node_csv_all_studies(out_dir=output_dir, node_list=unique_nodes)

    # Obtain study node data
    logger.info("Pulling data from study node")
    pull_study_node_dcc(driver=driver, out_dir=output_dir, study_id_list=unique_studies)

    # close the driver
    logger.info("Closing GraphDatabase driver")
    driver.close()

    # the output dir that contians per study per node csv
    output_dir_per_study_per_node = os.path.join(
        os.path.dirname(output_dir),
        os.path.basename(output_dir) + "_per_study_per_node",
    )

    return output_dir_per_study_per_node


@flow
def convert_csv_to_tsv_dcc(db_pulled_outdir: str, output_dir: str) -> None:
    """Converts all csv exports from query_db_to_csv to tsv files per study"""
    logger = get_run_logger()
    # fetch a list of csv files under folder db_pulled_outdir
    csv_list = list_type_files(file_dir=db_pulled_outdir, file_type=".csv")

    logger.info(f"List of csv files under {db_pulled_outdir}: {*csv_list,}")

    # export folder for tsv files
    export_folder = os.path.join(output_dir, "export_" + get_date())
    os.makedirs(export_folder, exist_ok=True)
    logger.info(f"Creating the output for writing output tsv files: {export_folder} ")

    # check if a file has more than one line
    def has_contents(path):
        with open(path, "rb") as f:
            f.readline()  # skip header
            return bool(
                f.readline()
            )  # if it has another line other than header, return True

    # converts every csv into tsv if it has records
    for file_path in csv_list:
        logger.info(f"processing csv file: {file_path}")
        if has_contents(file_path):
            logger.info(
                f"Pivoting long df to wide df and cleaning the data for file: {file_path}"
            )
            wider_df = pivot_long_df_wide_clean_dcc(file_path=file_path)

            if wider_df is None or wider_df.empty:
                logger.info(
                    f"Empty dataframe after pivot for file: {file_path}, skipping"
                )
                continue

            logger.info(f"Setting up links in wide df for file: {file_path}")
            wider_df = wide_df_setup_link_dcc(df_wide=wider_df)

            if wider_df is None or wider_df.empty:
                logger.info(
                    f"Empty dataframe after link setup for file: {file_path}, skipping"
                )
                continue

            logger.info(f"Writing tsv files for all studies from file: {file_path}")
            write_wider_df_all_dcc(wider_df, output_dir=export_folder, logger=logger)
        else:
            logger.info(f"Skipping empty csv file: {file_path}")
    return export_folder


def pivot_long_df_wide_clean_dcc(file_path: str) -> DataFrame:
    """Pivot the long df to wider df
    It also removes quotes from column names and value
    """
    df_long = pd.read_csv(file_path).drop_duplicates()

    def collapse(x):
        vals = list(dict.fromkeys(x))
        return vals[0] if len(vals) == 1 else ";".join(str(v) for v in vals)

    df_wide = (
        df_long.groupby(["startNodeId", "startNodePropertyName"])[
            "startNodePropertyValue"
        ]
        .agg(collapse)
        .reset_index()
        .pivot(
            index="startNodeId",
            columns="startNodePropertyName",
            values="startNodePropertyValue",
        )
        .reset_index()
    )

    df_wide = df_wide.merge(
        df_long[["startNodeId", "startNodeLabels"]].drop_duplicates(), on="startNodeId"
    )

    if "['study']" not in df_long["startNodeLabels"].unique().tolist():
        # Only merge linkedNodeId if it exists and has non-null values
        if "linkedNodeId" in df_long.columns and df_long["linkedNodeId"].notna().any():
            df_wide = df_wide.merge(
                df_long[["startNodeId", "linkedNodeId"]].drop_duplicates(),
                on="startNodeId",
            )
        else:
            df_wide["linkedNodeId"] = None

        if (
            "linkedNodeLabels" in df_long.columns
            and df_long["linkedNodeLabels"].notna().any()
        ):
            df_wide = df_wide.merge(
                df_long[["startNodeId", "linkedNodeLabels"]].drop_duplicates(),
                on="startNodeId",
            )
            df_wide["linkedNodeLabels"] = df_wide["linkedNodeLabels"].str.strip("['")
            df_wide["linkedNodeLabels"] = df_wide["linkedNodeLabels"].str.strip("']")
        else:
            df_wide["linkedNodeLabels"] = None

        if (
            "study_id" in df_long.columns
            and df_long["study_id"].notna().any()
        ):
            df_wide = df_wide.merge(
                df_long[["startNodeId", "study_id"]].drop_duplicates(),
                on="startNodeId",
            )
        else:
            df_wide["study_id"] = None

        df_wide["linkedNodeLabels"] = df_wide["linkedNodeLabels"].str.strip("['")
        df_wide["linkedNodeLabels"] = df_wide["linkedNodeLabels"].str.strip("']")

    # Remove quotes from column names
    df_wide.columns = df_wide.columns.str.strip('"')
    df_wide.columns = df_wide.columns.str.strip("'")

    # Only fix the node label
    df_wide["startNodeLabels"] = df_wide["startNodeLabels"].str.strip("['")
    df_wide["startNodeLabels"] = df_wide["startNodeLabels"].str.strip("']")

    df_wide["type"] = df_wide["startNodeLabels"]

    # Drop columns that exist — don't assume they're all present
    cols_to_drop = ["startNodeId", "created", "startNodeLabels", "updated", "uuid"]
    cols_to_drop = [c for c in cols_to_drop if c in df_wide.columns]
    df_wide.drop(cols_to_drop, axis=1, inplace=True)

    return df_wide


def wide_df_setup_link_dcc(df_wide: DataFrame) -> DataFrame:
    """Setup links in wide df"""
    print("setup links in wide df")
    if "study" not in df_wide["type"].unique().tolist():

        # Guard against missing link columns
        if (
            "linkedNodeLabels" not in df_wide.columns
            or df_wide["linkedNodeLabels"].isna().all()
        ):
            df_wide["study"] = df_wide.get("study_id", None)
            if "study_id" in df_wide.columns:
                df_wide.drop(columns=["study_id"], inplace=True)
            return df_wide

        df_wide["linkedNodeLabels"] = df_wide["linkedNodeLabels"] + ".guid"

        def collapse(x):
            vals = list(dict.fromkeys(x))
            return vals[0] if len(vals) == 1 else ";".join(str(v) for v in vals)

        df_wide_links = (
            df_wide.groupby(["guid", "linkedNodeLabels"])["linkedNodeId"]
            .agg(collapse)
            .reset_index()
            .pivot(index="guid", columns="linkedNodeLabels", values="linkedNodeId")
            .reset_index()
        )
        df_wide_links.columns.name = None

        df_wide_links = df_wide_links.merge(df_wide.drop_duplicates(), on="guid")
        df_wide_links = df_wide_links.drop(
            columns=[
                c
                for c in ["linkedNodeId", "linkedNodeLabels"]
                if c in df_wide_links.columns
            ]
        )
        df_wide = df_wide_links
        df_wide["study"] = df_wide["study_id"]
        df_wide.drop(columns=["study_id"], inplace=True)

    else:
        df_wide["study"] = df_wide["study_id"]

    return df_wide


def write_wider_df_all_dcc(wider_df: DataFrame, output_dir: str, logger) -> None:
    """writes tsv files per study per node to a study folder under output_dir"""

    # Guard against empty dataframe
    if wider_df is None or wider_df.empty:
        logger.info("Received empty dataframe, skipping write")
        return None

    if "type" not in wider_df.columns or wider_df["type"].dropna().empty:
        logger.info("No type column or no values in type column, skipping write")
        return None

    # get node label
    node_label = wider_df["type"].dropna().unique().tolist()[0]

    # export folder
    os.makedirs(output_dir, exist_ok=True)

    if "study" not in wider_df.columns or wider_df["study"].dropna().empty:
        logger.info(
            f"No study column or no values in study column for node {node_label}, skipping write"
        )
        return None

    # there should only be one study value in the wider_df
    study = wider_df["study"].dropna().unique().tolist()[0]
    logger.info(f"Writing node {node_label} tsv files for study {study}")
    wider_df.drop(columns=["study"], inplace=True)

    # drop duplicate rows to ensure unique entries before writing to file
    wider_df = wider_df.drop_duplicates()

    # create the output directory if not exist
    study_folder = os.path.join(output_dir, study)
    os.makedirs(study_folder, exist_ok=True)

    # node_study_tsv filename
    node_study_tsv_filename = study + "_" + node_label + ".tsv"
    wider_df.to_csv(
        os.path.join(study_folder, node_study_tsv_filename),
        sep="\t",
        index=False,
    )
    return None
