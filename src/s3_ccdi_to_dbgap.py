from prefect import flow, task, Task
from typing import List, TypeVar, Dict, Tuple
import warnings
from prefect.cache_policies import NO_CACHE
import sys
import os
from shutil import copy
import pandas as pd
import json
from pathlib import Path
import re
from src.utils import get_date, get_time, get_logger, ccdi_manifest_to_dict, check_ccdi_version

ExcelReader = TypeVar("ExcelReader")
DataFrame = TypeVar("DataFrame")
ExcelFile = TypeVar("ExcelFile")
Series = TypeVar("Series")


def check_participant_unique(sub_df: DataFrame, logger) -> None:
    """Check if any participant has two entries. It only gives warning
    if multiple rows of same participants with different records of sex occur
    """
    sub_df_size = sub_df.groupby("SUBJECT_ID").size()
    if sub_df_size.max() > 1:
        subject_warning = sub_df_size[sub_df_size > 1].index.tolist()
        logger.warning(
            f"Participants with more than one record were found:\n{*subject_warning,}"
        )
    else:
        pass


@task 
def create_meta_json(study_id: str) -> Dict:
    dict_name = study_id + "_" + get_date()
    file_name_pattern = study_id + "_dbGaP_submission.txt"
    sc_ds_filename = "SC_DS_" + file_name_pattern
    sa_ds_filename = "SA_DS_" + file_name_pattern
    ssm_ds_filename = "SSM_DS_" + file_name_pattern

    dict_files = []
    dict_files.append({"name": sc_ds_filename, "type": "subject_consent_file"})
    dict_files.append(
        {"name": "SC_DD.xlsx", "type": "subject_consent_data_dictionary_file"}
    )
    dict_files.append({"name": sa_ds_filename, "type": "sample_attributes"})
    dict_files.append({"name": "SA_DD.xlsx", "type": "sample_attributes_dd"})
    dict_files.append({"name": ssm_ds_filename, "type": "subject_sample_mapping_file"})
    dict_files.append(
        {"name": "SSM_DD.xlsx", "type": "subject_sample_mapping_data_dictionary_file"}
    )
    return_dict = {
        "NAME": dict_name,
        "FILES": dict_files,
    }
    return return_dict


@flow(log_prints=True, cache_policy=NO_CACHE)
def extract_ssm(manifest_path: str, logger) -> DataFrame:
    """Extract subject sample df and only keeps samples with
    participant/subject value
    """
    manifest_f = pd.ExcelFile(manifest_path)
    # get the manifest version
    manifest_version = check_ccdi_version(manifest_f)
    print(f"manifest version: {manifest_version}")

    workbook_dict = ccdi_manifest_to_dict(manifest_f)
    sample_sheet_df = workbook_dict["sample"]
    logger.info(f"Number of samples in sample sheet: {sample_sheet_df.shape[0]}")
    participant_samples = sample_sheet_df[
        ["participant.participant_id", "sample_id"]
    ].rename(
        columns={"participant.participant_id": "SUBJECT_ID", "sample_id": "SAMPLE_ID"}
    )

    # for non participant derived samples, which means pdx or cell_line samples, the path between participant and sample are different for version 1.0.0 and 2.2.0
    # Version 1.0.0 follows participant <- sample1<- pdx/cell_line <- sample2
    # Version 2.2.0 follows participant <- pdx/cell_line <- sample
    if participant_samples["SUBJECT_ID"].isna().any():
        df_to_report = sample_sheet_df[participant_samples["SUBJECT_ID"].isna()][
            ["cell_line.cell_line_id", "pdx.pdx_id", "sample_id"]
        ]
        logger.warning(
            f"{df_to_report.shape[0]} samples were not derived from participants. The script will trace back to the participant id in the manifest:\n"
            + df_to_report.to_markdown(
                tablefmt="fancy_grid",
                index=False,
            )
        )
        participant_sample_mapping_df = sample_sheet_df[
            ~(participant_samples["SUBJECT_ID"].isna())
        ][["participant.participant_id", "sample_id"]]
        pdx_sample_mapping_df = sample_sheet_df[
            ~(sample_sheet_df["pdx.pdx_id"].isna())
        ][["pdx.pdx_id", "sample_id"]]
        cell_line_sample_mapping_df = sample_sheet_df[
            ~(sample_sheet_df["cell_line.cell_line_id"].isna())
        ][["cell_line.cell_line_id", "sample_id"]]

        append_df = pd.DataFrame(columns=["SUBJECT_ID", "SAMPLE_ID"])

        # test the manifest version
        version_two_above_pattern = re.compile(r"(?:[2-9]|[1-9]\d+)\.")
        # this is when the version below 2.x, so basically v1.0.0
        if not bool(version_two_above_pattern.match(manifest_version)): 
            if pdx_sample_mapping_df.shape[0] > 0:
                pdx_sheet_df = workbook_dict["pdx"]
                sample_pdx_mapping_df = pdx_sheet_df[
                    ~pdx_sheet_df["sample.sample_id"].isna()
                ][["sample.sample_id", "pdx_id"]]
                for _, row in pdx_sample_mapping_df.iterrows():
                    pdx_id = row["pdx.pdx_id"]
                    sample_id = row["sample_id"]
                    # it should only have one match or no match because pdx can point to study node
                    if pdx_id in sample_pdx_mapping_df["pdx_id"].tolist():
                        upper_sample_id = sample_pdx_mapping_df[
                            sample_pdx_mapping_df["pdx_id"] == pdx_id
                        ]["sample.sample_id"].values[0]
                        # should only have one match
                        # in some situation, the sample_id might point back to the pdx again, which is an error
                        try:
                            upper_participant_id = participant_sample_mapping_df[
                                participant_sample_mapping_df["sample_id"]
                                == upper_sample_id
                            ]["participant.participant_id"].values[0]
                            record_to_append = pd.DataFrame.from_records(
                                [
                                    {
                                        "SUBJECT_ID": upper_participant_id,
                                        "SAMPLE_ID": sample_id,
                                    }
                                ]
                            )
                            append_df = pd.concat(
                                [append_df, record_to_append], ignore_index=True
                            )
                        except IndexError as e:
                            raise IndexError(
                                f"sample {upper_sample_id} doesn't have a participant_id it points to. Please fix!"
                            )

                    else:
                        print(f"pdx {pdx_id} doesn't have a parent id from sample node")
                        print(
                            pdx_sheet_df[pdx_sheet_df["pdx_id"] == pdx_id][
                                ["study.study_id", "sample.sample_id", "pdx_id"]
                            ]
                        )
            else:
                pass

            if cell_line_sample_mapping_df.shape[0] > 0:
                cell_line_sheet_df = workbook_dict["cell_line"]
                sample_cell_line_mapping_df = cell_line_sheet_df[
                    ~cell_line_sheet_df["sample.sample_id"].isna()
                ][["sample.sample_id", "cell_line_id"]]
                for _, row in cell_line_sample_mapping_df.iterrows():
                    cell_line_id = row["cell_line.cell_line_id"]
                    sample_id = row["sample_id"]
                    # it should only have one match or no match because some cell_line can poin to study
                    if cell_line_id in sample_cell_line_mapping_df["cell_line_id"].tolist():
                        upper_sample_id = sample_cell_line_mapping_df[
                            sample_cell_line_mapping_df["cell_line_id"] == cell_line_id
                        ]["sample.sample_id"].values[0]
                        # should only have one match
                        # in some situation, the sample_id might point back to the cell_id again, which is an error
                        try:
                            upper_participant_id = participant_sample_mapping_df[
                                participant_sample_mapping_df["sample_id"]
                                == upper_sample_id
                            ]["participant.participant_id"].values[0]
                            record_to_append = pd.DataFrame.from_records(
                                [
                                    {
                                        "SUBJECT_ID": upper_participant_id,
                                        "SAMPLE_ID": sample_id,
                                    }
                                ]
                            )
                            append_df = pd.concat(
                                [append_df, record_to_append], ignore_index=True
                            )
                        except IndexError as e:
                            raise IndexError(
                                f"sample {upper_sample_id} doesn't have a participant id it points to. Please fix!"
                            )
                    else:
                        print(
                            f"cell_line {cell_line_id} doesn't have a parent id from sample node"
                        )
                        print(
                            cell_line_sheet_df[
                                cell_line_sheet_df["cell_line_id"] == cell_line_id
                            ][["study.study_id", "sample.sample_id", "cell_line_id"]]
                        )
            else:
                pass
        # when the version is v2.2.0 and above
        else:
            if pdx_sample_mapping_df.shape[0] > 0:
                pdx_sheet_df = workbook_dict["pdx"]
                participant_pdx_mapping_df = pdx_sheet_df[["participant.participant_id", "pdx_id"]] # pdx in v2.2.0 can only point to participant
                merge_participant_pdx_sample_df = pdx_sample_mapping_df.merge(participant_pdx_mapping_df, left_on="pdx.pdx_id", right_on="pdx_id", how="left")
                record_to_append = merge_participant_pdx_sample_df[["participant.participant_id", "sample_id"]]
                record_to_append = record_to_append.rename(
                    columns={"participant.participant_id": "SUBJECT_ID", "sample_id": "SAMPLE_ID"}
                )
                append_df = pd.concat(
                    [append_df, record_to_append], ignore_index=True
                )
            else:
                pass # no pdx drived samples

            if cell_line_sample_mapping_df.shape[0] > 0:
                cell_line_sheet_df = workbook_dict["cell_line"]
                participant_cell_line_mapping_df = cell_line_sheet_df[["participant.participant_id", "cell_line_id"]] # cell_line in v2.2.0 can only point to participant
                merge_participant_cell_line_sample_df = cell_line_sample_mapping_df.merge(participant_cell_line_mapping_df, left_on="cell_line.cell_line_id", right_on="cell_line_id", how="left")
                record_to_append = merge_participant_cell_line_sample_df[["participant.participant_id", "sample_id"]]
                record_to_append = record_to_append.rename(
                    columns={"participant.participant_id": "SUBJECT_ID", "sample_id": "SAMPLE_ID"}
                )
                append_df = pd.concat(
                    [append_df, record_to_append], ignore_index=True
                )
            else:
                pass # no cell_line drived samples
                
        # concatenate participant_samples and append_df
        # append can be empty if no pdx or cell_line derived samples
        participant_samples = pd.concat(
            [participant_samples, append_df], ignore_index=True
        )
        logger.info(
            f"Number of samples with mapped participant id: {participant_samples.shape[0]}"
        )
    else:
        pass

    participant_samples = (
        participant_samples.dropna(subset=["SUBJECT_ID", "SAMPLE_ID"], how="any")
        .drop_duplicates()
        .reset_index(drop=True)
    )

    return participant_samples


@task
def extract_sc(
    participant_sheet: DataFrame, 
    #participant_samples: DataFrame, # remove 
    consent_map: dict, logger
) -> DataFrame:
    """Extract subject consent df"""

    # extract participant, sex, and consent columns
    subject_consent = participant_sheet[["participant_id", "sex_at_birth", "consent_group.consent_group_id"]]
    subject_consent = subject_consent.rename(
        columns={"participant_id": "SUBJECT_ID", "sex_at_birth": "SEX"}
    )
    # convert consent group id (an alphanumeric) to consent group number (an integer)
    subject_consent["CONSENT"] = subject_consent["consent_group.consent_group_id"].map(consent_map)
    subject_consent = subject_consent.drop(columns=["consent_group.consent_group_id"])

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
    # dbGaP accepts participants without samples. Details in CCDIDC-3219
    #subject_w_sample = participant_samples["SUBJECT_ID"].unique().tolist()
    #if subject_consent.shape[0] > len(subject_w_sample):
    #    subject_to_remove = subject_consent.loc[
    #        ~subject_consent["SUBJECT_ID"].isin(subject_w_sample)
    #    ]
    #    logger.warning(
    #        f"{subject_to_remove.shape[0]} subjects were removed due to lack of sample:\n"
    #        + subject_to_remove.to_markdown(tablefmt="fancy_grid", index=False)
    #    )
    #    subject_consent = subject_consent.loc[
    #        subject_consent["SUBJECT_ID"].isin(subject_w_sample)
    #    ]
    #else:
    #    pass

    return subject_consent


@task
def extract_sa(
    sample_sheet: DataFrame, participant_sample: DataFrame, logger
) -> DataFrame:
    """Extract sample attribute df and only keep
    sample ids derived from participant
    """
    sample_attribute = sample_sheet[["sample_id", "sample_tumor_status"]].rename(
        columns={"sample_id": "SAMPLE_ID", "sample_tumor_status": "SAMPLE_TUMOR_STATUS"}
    )
    sample_attribute = (
        sample_attribute.dropna(subset=["SAMPLE_ID"])
        .drop_duplicates()
        .reset_index(drop=True)
    )
    unique_samples = participant_sample["SAMPLE_ID"].unique().tolist()
    sample_attribute = sample_attribute.loc[
        sample_attribute["SAMPLE_ID"].isin(unique_samples)
    ]
    return sample_attribute


@task
def check_mapping(
    subject_consent: DataFrame,
    subject_sample: DataFrame,
    sample_tumor: DataFrame,
    logger,
) -> None:
    """This returns logging error if there is an error of mapping
    identified between these three df. It likely to occure if there is
    mapping issue with previous dbGaP submission files.
    """
    logger.info("Start checking subject sample mapping between SC, SSM, and SA records")
    unique_sample_ids = subject_sample["SAMPLE_ID"].unique().tolist()
    unique_participant_ids = subject_sample["SUBJECT_ID"].unique().tolist()
    new_subject_id = [
        i for i in subject_consent["SUBJECT_ID"] if i not in unique_participant_ids
    ]
    new_sample_id = [k for k in sample_tumor["SAMPLE_ID"] if k not in unique_sample_ids]
    # comment out this section. CCDIDC-3219: Participant without samples are allowed in dbgap submission.
    ## check if all subjects in SC can be found in SSM
    #if len(new_subject_id) > 0:
    #    logger.error(
    #        f"These subjects in SUBJECT CONSENT can't be found in SUBJECT SAMPLE and please fix this before submission:\n{*new_subject_id,}"
    #    )
    #else:
    #    pass
    # check if all all samples in SA can be found in SSM
    if len(new_sample_id) > 0:
        logger.error(
            f"These samples in SAMPLE ATTRIBUTE can't be found in SUBJECT SAMPLE and please fix this before submission:\n{*new_sample_id,}"
        )
    else:
        pass
    # check if sample_ID is associated with multiple subjects
    subject_sample_groupby = subject_sample.groupby("SAMPLE_ID").size()
    if subject_sample_groupby.max() > 1:
        sample_to_fix = subject_sample_groupby[
            subject_sample_groupby > 1
        ].index.tolist()
        logger.error(
            f"These SAMPLE_ID are associated with multiple SUBJECT_ID and please fix this before submission:\n"
            + subject_sample.loc[subject_sample["SAMPLE_ID"].isin(sample_to_fix)]
            .sort_values(by=["SAMPLE_ID"])
            .to_markdown(tablefmt="fancy_grid", index=False)
        )
    else:
        pass

# Commented out due to changes in synonym handling, CCDIDC-1793
def check_synonym(synonym_df: DataFrame) -> tuple:
    subject_synonym = False
    sample_synonym = False
    # if synonym_df.empty:
    #     pass
    # else:
    #     # filter rows of participant.participant_id nonempty and repository_of_synonym_id not equal to dbgap
    #     subject_synonym_df = synonym_df[
    #         (synonym_df["participant.participant_id"].notna())
    #         & (synonym_df["repository_of_synonym_id"] != "dbGaP")
    #     ]
    #     if subject_synonym_df.empty:
    #         pass
    #     else:
    #         subject_synonym = True

    #     sample_synonym_df = synonym_df[
    #         synonym_df["repository_of_synonym_id"] == "BioSample"
    #     ]
    #     if sample_synonym_df.empty:
    #         pass
    #     else:
    #         sample_synonym = True
    return (subject_synonym, sample_synonym)


class DD_dataframe(Task):
    """
    A class to help create dataframes and store the needed information 
    for dbGaP-compliant Data Dictionary (DD) files.
    """

    def __init__(self, consent_values=None) -> None:
        
        # set GRU as default consent value
        if consent_values is None:
            consent_values = ["1=General Research Use (GRU)"]

        self.subject_consent_dd = {
            "VARNAME": ["VARDESC", "TYPE", "VALUES"],
            "SUBJECT_ID": ["Subject ID", "string"],
            "CONSENT": [
                "Consent group as determined by DAC",
                "encoded value",
                *consent_values
            ],
            "SEX": [
                "Biological sex",
                "encoded value",
                "1=Male",
                "2=Female",
                "UNK=Unknown",
            ],
        }
        self.subject_consent_dd_synonym = {
            "VARNAME": ["VARDESC", "TYPE", "VALUES"],
            "SUBJECT_ID": ["Subject ID", "string"],
            "CONSENT": [
                "Consent group as determined by DAC",
                "encoded value",
                *consent_values
            ],
            "SEX": [
                "Biological sex",
                "encoded value",
                "1=Male",
                "2=Female",
                "UNK=Unknown",
            ],
            "SUBJECT_SOURCE": ["Source repository where subjects originate", "string"],
            "SOURCE_SUBJECT_ID": ["Subject ID used in the Source Repository", "string"],
        }
        self.subject_sample_dd = {
            "VARNAME": ["VARDESC", "TYPE", "VALUES"],
            "SUBJECT_ID": ["Subject ID", "string"],
            "SAMPLE_ID": ["Sample ID", "string"],
        }
        self.sample_tumor_dd = {
            "VARNAME": ["VARDESC", "TYPE", "VALUES"],
            "SAMPLE_ID": ["Sample ID", "string"],
            "SAMPLE_TUMOR_STATUS": ["Sample Tumor Status", "Status"],
        }
        self.sample_tumor_dd_synonym = {
            "VARNAME": ["VARDESC", "TYPE", "VALUES"],
            "SAMPLE_ID": ["Sample ID", "string"],
            "SAMPLE_TUMOR_STATUS": ["Sample Tumor Status", "Status"],
            "SAMPLE_SOURCE": ["Source Repository where samples originate", "string"],
            "SOURCE_SAMPLE_ID": ["Sample ID used in the Source Repository", "string"],
        }

    @classmethod
    def create_dd_df(self, dd_dict: Dict) -> DataFrame:
        df = pd.DataFrame(
            dict([(key, pd.Series(value)) for key, value in dd_dict.items()])
        ).transpose()
        df = df.reset_index()
        return df

    def create_dd_all(self, subject_synonym: bool, sample_synonym: bool) -> Tuple:
        if subject_synonym:
            subject_consent_dd_output = self.create_dd_df(
                self.subject_consent_dd_synonym
            )
        else:
            subject_consent_dd_output = self.create_dd_df(self.subject_consent_dd)

        subject_sample_dd_output = self.create_dd_df(self.subject_sample_dd)

        if sample_synonym:
            sample_tumor_dd_output = self.create_dd_df(self.sample_tumor_dd_synonym)
        else:
            sample_tumor_dd_output = self.create_dd_df(self.sample_tumor_dd)

        return (
            subject_consent_dd_output,
            subject_sample_dd_output,
            sample_tumor_dd_output,
        )


class Pre_dbGaP_combine(Task):
    def __init__(
        self,
        pre_sub_dir: List,
        subject_consent: DataFrame,
        subject_sample: DataFrame,
        sample_tumor: DataFrame,
        logger,
    ) -> None:
        self.pre_sub_dir = pre_sub_dir
        self.subject_consent = subject_consent
        self.subject_sample = subject_sample
        self.sample_tumor = sample_tumor
        self.logger = logger

    def read_pre_dir(self):
        item_list = [i for i in os.listdir(self.pre_sub_dir) if "txt" in i]
        pre_subject_consent = [k for k in item_list if "SC_DS_" in k][0]
        pre_subject_sample = [j for j in item_list if "SSM_DS_" in j][0]
        pre_sample_tumor = [l for l in item_list if "SA_DS_" in l][0]
        self.logger.info(
            f"Previous dbGaP submission files were found:\n{pre_subject_consent}\n{pre_subject_sample}\n{pre_sample_tumor}"
        )

        pre_subject_consent_df = pd.read_csv(
            os.path.join(self.pre_sub_dir, pre_subject_consent),
            sep="\t",
            header=0,
            dtype=str,
        )
        pre_subject_sample_df = pd.read_csv(
            os.path.join(self.pre_sub_dir, pre_subject_sample),
            sep="\t",
            header=0,
            dtype=str,
        )
        pre_sample_tumor_df = pd.read_csv(
            os.path.join(self.pre_sub_dir, pre_sample_tumor),
            sep="\t",
            header=0,
            dtype=str,
        )

        combined_subject_consent = pd.concat(
            [pre_subject_consent_df, self.subject_consent], ignore_index=True
        ).drop_duplicates()
        combined_subject_sample = pd.concat(
            [pre_subject_sample_df, self.subject_sample], ignore_index=True
        ).drop_duplicates()
        combined_sample_tumor = pd.concat(
            [pre_sample_tumor_df, self.sample_tumor], ignore_index=True
        ).drop_duplicates()

        return combined_subject_consent, combined_subject_sample, combined_sample_tumor

# Commented out due to changes in synonym handling, CCDIDC-1793
# class AddSynonym:
#     def __init__(self, synonym_df: DataFrame) -> None:
#         self.synonym_df = synonym_df

#     def slice_subject_synonym(self):
#         # filter rows with participant.participant_id nonempty, and the repository_of_synonym_id not equal to dbgap
#         subject_synonym_df = self.synonym_df[
#             (self.synonym_df["participant.participant_id"].notna())
#             & (self.synonym_df["repository_of_synonym_id"] != "dbGaP")
#             & (self.synonym_df["repository_of_synonym_id"] != "dbgap_subject_id")
#         ][
#             ["participant.participant_id", "associated_id", "repository_of_synonym_id"]
#         ].dropna(
#             subset=["participant.participant_id"], how="all"
#         )
#         # print(subject_synonym_df.to_markdown())
#         return subject_synonym_df

#     def slice_sample_synonym(self):
#         sample_synonym_df = self.synonym_df[
#             self.synonym_df["repository_of_synonym_id"] == "BioSample"
#         ][["sample.sample_id", "associated_id", "repository_of_synonym_id"]].dropna(
#             subset=["sample.sample_id"], how="all"
#         )
#         # print(sample_synonym_df.to_markdown())
#         return sample_synonym_df

#     def merge_subject_synonym(self, subject_consent_df: DataFrame) -> DataFrame:
#         subject_synonym_df = self.slice_subject_synonym()
#         subject_synonym_df = subject_synonym_df.rename(
#             columns={
#                 "participant.participant_id": "SUBJECT_ID",
#                 "repository_of_synonym_id": "SUBJECT_SOURCE",
#                 "associated_id": "SOURCE_SUBJECT_ID",
#             }
#         )

#         # if SUBJECT_ID is not unique, determine the largest number of duplication.
#         if subject_synonym_df["SUBJECT_ID"].duplicated().any():
#             max_duplication = subject_synonym_df["SUBJECT_ID"].value_counts().max()
#             # Then create a new set of SUBJECT_SOURCE and SUBJECT_SOURCE_ID columns counting up to the maximum duplication, starting from 2.
#             # For examples, if there are 3 rows with the same SUBJECT_ID, the first column will be SUBJECT_SOURCE and SUBJECT_SOURCE_ID, followed by SUBJECT_SOURCE_2 and SUBJECT_SOURCE_ID_2, and so on.
#             for i in range(2, max_duplication + 1):
#                 subject_synonym_df[f"SOURCE_SUBJECT_ID_{i}"] = ""
#                 subject_synonym_df[f"SUBJECT_SOURCE_{i}"] = ""

#             # Iterate through the rows of subject_synonym_df and fill in the new columns accordingly.
#             subject_synonym_df = subject_synonym_df.reset_index(drop=True)
#             # For each unqiue SUBJECT_ID, find all SUBJECT_IDs that have multiple rows.
#             for subject_id in subject_synonym_df["SUBJECT_ID"].unique():
#                 print(f"Processing SUBJECT_ID: {subject_id}")
#                 rows = subject_synonym_df[
#                     subject_synonym_df["SUBJECT_ID"] == subject_id
#                 ]
#                 # If there are multiple rows, starting with the lowest index row, fill in the new columns up to the number of duplications.
#                 # Drop the duplicate rows that were added onto the first occurence, keeping the first occurrence.
#                 if len(rows) > 1:
#                     for idx, (index, row) in enumerate(rows.iterrows()):
#                         if idx == 0:
#                             continue
#                         else:
#                             subject_synonym_df.at[
#                                 rows.index[0], f"SOURCE_SUBJECT_ID_{idx + 1}"
#                             ] = row["SOURCE_SUBJECT_ID"]
#                             subject_synonym_df.at[
#                                 rows.index[0], f"SUBJECT_SOURCE_{idx + 1}"
#                             ] = row["SUBJECT_SOURCE"]
#                     # Drop the duplicate rows that were added onto the first occurence, keeping the first occurrence
#                     subject_synonym_df = subject_synonym_df.drop(rows.index[1:])
#                 else:
#                     continue
#             subject_synonym_df = subject_synonym_df.reset_index(drop=True)

#         else:
#             pass

#         # left merged with subject_consent_df
#         merged_subject_df = subject_consent_df.merge(
#             subject_synonym_df, how="left", on="SUBJECT_ID"
#         )
#         return merged_subject_df

#     def merge_sample_synonym(self, sample_attribute_df: DataFrame) -> DataFrame:
#         sample_synonym_df = self.slice_sample_synonym()
#         sample_synonym_df = sample_synonym_df.rename(
#             columns={
#                 "sample.sample_id": "SAMPLE_ID",
#                 "repository_of_synonym_id": "SAMPLE_SOURCE",
#                 "associated_id": "SOURCE_SAMPLE_ID",
#             }
#         )
#         # left merged with sample_attribute_df
#         merged_sample_df = sample_attribute_df.merge(
#             sample_synonym_df, how="left", on="SAMPLE_ID"
#         )
#         return merged_sample_df


@flow(
    name="CCDI_to_dbGaP_submission",
    flow_run_name="CCDI_to_dbGAP_submission_" + f"{get_time()}",
)
def CCDI_to_dbGaP(manifest: str, pre_submission=None) -> tuple:
    logger = get_logger(loggername="CCDI_to_dbGaP_submission", log_level="info")
    logger_filename = "CCDI_to_dbGaP_submission_" + get_date() + ".log"

    try:
        manifest_f = pd.ExcelFile(manifest)
        # create a dict using the CCDI manifest
        workbook_dict = ccdi_manifest_to_dict(manifest_f)
        logger.info(f"Reading the validated CCDI manifest {manifest}")
    except FileNotFoundError as err:
        logger.error(err)
        sys.exit()
    except ValueError as err:
        logger.error(err)
        sys.exit()
    except:
        logger.error(f"Issue occurred while openning file {manifest}")
        sys.exit()

    # extract study, particpant, and sample sheets
    study_df = workbook_dict["study"]
    consent_df = workbook_dict["consent_group"]
    participant_df = workbook_dict["participant"]
    sample_df = workbook_dict["sample"]
    synonym_df = workbook_dict["synonym"]

    # create consent map dict to match consent id -> consent number
    # e.g. {"phs000000_GRU": "1", "phs000000_IRB": "2", "phs000000_HMB": "3"}

    required_cols = {"consent_group_id", "consent_group_name", "consent_group_suffix"}
    
    if required_cols.issubset(consent_df.columns):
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

    # this has been commented out/reworked to handle multiple consent groups
    #if pd.isna(study_consent):
    #    study_consent = "GRU"
    #    logger.warning(
    #        "No CONSENT value found in CCDI study manifest. All Consent is assumed to be GRU"
    #    )
    #    # Study is GRU, flag non-GRU as False
    #    non_gru = False
    #elif study_consent == "GRU":
    #    logger.info(f"Consent {study_consent} was found in CCDI study manifest")
    #    # Study is GRU, flag non-GRU as False
    #    non_gru = False
    #else:
    #    logger.error(
    #        f"The following study consent codes were found in CCDI study manifest, which contain non-GRU value(s): {study_consent} Please review/fix the encoded value for CONSENT in SC_DD.xlsx before submission."
    #    )
    #    # create a non-GRU boolean flag to trigger the directory creation later
    #    non_gru = True

    # check synonym of subject and sample in synonym tab
    (subject_synonym, sample_synonym) = check_synonym(synonym_df=synonym_df)
    if any([subject_synonym, sample_synonym]):
        logger.info(f"Synonym check for subject: {subject_synonym}")
        logger.info(f"Synonym check for sample: {sample_synonym}")
    else:
        logger.info("No synonym was found for subject or sample")

    # dbgap submission is sample centered. Extract SSM information for first
    # subject_sample SSM df
    subject_sample = extract_ssm(manifest_path=manifest, logger=logger)

    # subject_consent df
    subject_consent = extract_sc(
        participant_sheet=participant_df,
        # CCDIDC-3219 Keep participants without samples
        #participant_samples=subject_sample,
        consent_map=consent_map,
        logger=logger,
    )

    # Commented out due to changes in synonym handling, CCDIDC-1793
    # if subject_synonym:
    #     subject_consent = AddSynonym(synonym_df=synonym_df).merge_subject_synonym(
    #         subject_consent_df=subject_consent
    #     )
    #     # since synonyms exist, we need to check how many extra columns were added.
    #     # extra_col_count is equal to the largest number column suffix number.
    #     extra_col_count = 1
    #     for col in subject_consent.columns:
    #         if "SUBJECT_SOURCE_" in col:
    #             try:
    #                 col_num = int(col.split("_")[-1])
    #                 if col_num > extra_col_count:
    #                     extra_col_count = col_num
    #             except ValueError:
    #                 continue
    # else:
    #     pass

    # check if each participant only appears in one row
    check_participant_unique(sub_df=subject_consent, logger=logger)

    # sample_tumor df
    sample_tumor = extract_sa(
        sample_sheet=sample_df, participant_sample=subject_sample, logger=logger
    )

    # Commented out due to changes in synonym handling, CCDIDC-1793
    # if sample_synonym:
    #     sample_tumor = AddSynonym(synonym_df=synonym_df).merge_sample_synonym(
    #         sample_attribute_df=sample_tumor
    #     )
    # else:
    #     pass

    # create DD_dataframes and pass consent values to it 
    (
        subject_consent_dd_df,
        subject_sample_dd_df,
        sample_tumor_dd_df,
    ) = DD_dataframe(consent_values=consent_values_list).create_dd_all(
        subject_synonym=subject_synonym, sample_synonym=sample_synonym
    )

    # # If extra_col_count exists, add extra rows to subject_consent_dd_df
    # # The extra rows will be SUBJECT_SOURCE_2, SOURCE_SUBJECT_ID_2, SUBJECT_SOURCE_3, SOURCE_SUBJECT_ID_3, etc.
    # # Each row should have columns: VARNAME, VARDESC, TYPE, VALUES (matching the existing DataFrame structure).
    # # The new rows should be appended to the end, with values aligned to these columns (not shifted).
    # if subject_synonym and extra_col_count > 1:
    #     for i in range(2, extra_col_count + 1):
    #         new_row_source = pd.DataFrame([{
    #             'index':f"SUBJECT_SOURCE_{i}",
    #             0:"Source repository where subjects originate",
    #             1:"string",
    #         }])
    #         new_row_id = pd.DataFrame([{
    #             'index': f"SOURCE_SUBJECT_ID_{i}",
    #             0: "Subject ID used in the Source Repository",
    #             1: "string",
    #         }])
    #         subject_consent_dd_df = pd.concat(
    #             [subject_consent_dd_df, new_row_source, new_row_id],
    #             ignore_index=True
    #         )
    # else:
    #     pass

    if pre_submission is not None:
        try:
            # look for files with txt extension
            (
                subject_consent,
                subject_sample,
                sample_tumor,
            ) = Pre_dbGaP_combine(
                pre_sub_dir=pre_submission,
                subject_consent=subject_consent,
                subject_sample=subject_sample,
                sample_tumor=sample_tumor,
                logger=logger,
            ).read_pre_dir()
        except FileNotFoundError as err:
            logger.error(f"Directory {pre_submission} does not exit")
            logger.warning("Script proceeds without previous submission info")
        except PermissionError as err:
            logger.error(f"Permission denied for directory {pre_submission}")
            logger.warning("Script proceeds without previous submission info")
        except BaseException as err:
            logger.error(f"Unexpected error occurred: {err}")
            logger.warning("Script proceeds without previous submission info")
    else:
        logger.warning("No previous submission directory was provided")

    # Check mapping error before output writing
    check_mapping(
        subject_consent=subject_consent,
        subject_sample=subject_sample,
        sample_tumor=sample_tumor,
        logger=logger,
    )

    # Have to change the property to pull study_id since we now have to go through consent_group to get information.
    # A dbGaP submission will only be one study_id, so we will just take the value from the study node.
    # prepare meta json output
    #study_id = participant_df["study.study_id"][0]
    study_id = study_df["study_id"][0]

    meta_dict = create_meta_json(study_id)

    # create output directory
    output_dir_path = os.path.join(
        os.getcwd(), study_id + "_dbGaP_submission_" + get_date()
    )
    output_folder_name = study_id + "_dbGaP_submission_" + get_date()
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
    subject_consent_dd_df.to_excel(
        os.path.join(output_dir_path, "SC_DD.xlsx"), header=False, index=False
    )
    subject_sample_dd_df.to_excel(
        os.path.join(output_dir_path, "SSM_DD.xlsx"), header=False, index=False
    )
    sample_tumor_dd_df.to_excel(
        os.path.join(output_dir_path, "SA_DD.xlsx"), header=False, index=False
    )
    logger.info("Writing 3 DD files")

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
    logger.info("Writing SC_DS, SSM_DS, SA_DS files")

    # write meta json to file
    with open(os.path.join(output_dir_path, "metadata.json"), "w") as fp:
        json.dump(meta_dict, fp)
    logger.info("Writing metadata.json")

    logger.info("Script finished!")

    return (output_folder_name, logger_filename)

