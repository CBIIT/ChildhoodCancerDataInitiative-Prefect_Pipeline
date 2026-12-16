from prefect import flow, get_run_logger
import os
import warnings
import pandas as pd
import numpy as np
import boto3
import re
from datetime import date
from src.utils import set_s3_session_client, get_time
from botocore.exceptions import ClientError
import openpyxl
from openpyxl.utils.dataframe import dataframe_to_rows
import uuid
from shutil import copy


@flow(
    name="CCDI_CatchERRy",
    log_prints=True,
    flow_run_name="CCDI_CatchERRy_" + f"{get_time()}",
)
def CatchERRy(file_path: str, template_path: str):  # removed profile
    catcherr_logger = get_run_logger()
    ##############
    #
    # File name rework
    #
    ##############
    # Determine file ext and abs path
    file_name = os.path.splitext(os.path.split(os.path.relpath(file_path))[1])[0]
    file_ext = os.path.splitext(file_path)[1]
    file_dir_path = os.path.split(os.path.relpath(file_path))[0]

    if file_dir_path == "":
        file_dir_path = "."

    # obtain the date
    def refresh_date():
        today = date.today()
        today = today.strftime("%Y%m%d")
        return today

    todays_date = refresh_date()

    # Output file name based on input file name and date/time stamped.
    output_file = file_name + "_CatchERR" + todays_date

    ##############
    #
    # Pull Dictionary Page to create node pulls
    #
    ##############

    catcherr_logger.info("Reading CCDI template file")

    def read_xlsx(file_path: str, sheet: str):
        # Read in excel file
        warnings.simplefilter(action="ignore", category=UserWarning)
        df = pd.read_excel(
            file_path,
            sheet,
            dtype="string",
            keep_default_na=False,
            na_values=[
                "",
                "#N/A",
                "#N/A N/A",
                "#NA",
                "-1.#IND",
                "-1.#QNAN",
                "-NaN",
                "-nan",
                "1.#IND",
                "1.#QNAN",
                "<NA>",
                "N/A",
                "NA",
                "NULL",
                "NaN",
                # "None",
                "n/a",
                "nan",
                "null",
            ],
        )

        # Remove leading and trailing whitespace from all cells
        df = df.applymap(lambda x: x.strip() if isinstance(x, str) else x)

        return df

    # create workbook
    xlsx_model = pd.ExcelFile(template_path)

    # create dictionary for dfs
    model_dfs = {}

    # read in dfs and apply to dictionary
    for sheet_name in xlsx_model.sheet_names:
        model_dfs[sheet_name] = read_xlsx(xlsx_model, sheet_name)

    # pull out the non-metadata table and then remove them from the dictionary
    # readme_df=model_dfs["README and INSTRUCTIONS"]
    dict_df = model_dfs["Dictionary"]
    tavs_df = model_dfs["Terms and Value Sets"]

    # create a list of all properties and a list of required properties
    # all_properties=set(dict_df['Property'])
    # required_properties=set(dict_df[dict_df["Required"].notna()]["Property"])

    ##############
    #
    # Read in TaVS page to create value checks
    #
    ##############

    # Read in Terms and Value sets page to obtain the required value set names.
    tavs_df = tavs_df.dropna(how="all").dropna(how="all", axis=1)

    ##############
    #
    # Read in data
    #
    ##############

    catcherr_logger.info("Reading CCDI manifest file")

    # create workbook
    xlsx_data = pd.ExcelFile(file_path)

    # create dictionary for dfs
    meta_dfs = {}

    # read in dfs and apply to dictionary
    for sheet_name in xlsx_data.sheet_names:
        meta_dfs[sheet_name] = read_xlsx(xlsx_data, sheet_name)
    # close xlsx_data object
    xlsx_data.close()

    # remove model tabs from the meta_dfs
    del meta_dfs["README and INSTRUCTIONS"]
    del meta_dfs["Dictionary"]
    del meta_dfs["Terms and Value Sets"]

    # create a list of present tabs
    dict_nodes = set(list(meta_dfs.keys()))

    ##############
    #
    # Go through each tab and remove completely empty tabs
    #
    ##############
    catcherr_logger.info("Removing empty tabs from the manifest file")

    for node in dict_nodes:
        # see if the tab contain any data
        test_df = meta_dfs[node]
        test_df = test_df.drop("type", axis=1)
        test_df = test_df.dropna(how="all").dropna(how="all", axis=1)
        # if there is no data, drop the node/tab
        if test_df.empty:
            del meta_dfs[node]

    # determine nodes again
    dict_nodes = set(list(meta_dfs.keys()))

    # CCDIDC-1775
    # The following two sections are commented out as they are not currently used.
    # These could be useful in the future, so they are left here for reference.
    # These were meant to fix issues with empty rows and regex issues in the nodes.
    # They haven't fixed the issues that were encountered, so they are not currently used.
    # But these might be helpful in the future if similar issues arise.

    # ##############
    # #
    # # Check nodes for extra empty rows that might cause issues
    # #
    # ##############
    # catcherr_logger.info("Removing rows where 'type' is NaN from each node")

    # for node in dict_nodes:
    #     df = meta_dfs[node]
    #     # if there is a row that does not have a value in the column "type", drop that row, and send a warning
    #     if "type" in df.columns:
    #         empty_rows = df[df["type"].isna()]
    #         if not empty_rows.empty:
    #             catcherr_logger.warning(
    #                 f"Node {node} has empty rows that will be removed: {empty_rows.index.tolist()}"
    #             )
    #             print(
    #                 f"Node {node} has empty rows that will be removed: {empty_rows.index.tolist()}",
    #                 file=outf,
    #             )
    #             df = df.dropna(subset=["type"])
    #             meta_dfs[node] = df

    # ##############
    # #
    # # Check nodes for any formatting regex issues, such as \n, \r, \t, multiple spaces or just a space as a value.
    # #
    # ##############
    # catcherr_logger.info("Formatting each node to remove regex issues")

    # for node in dict_nodes:
    #     catcherr_logger.info(f"Formatting node: {node}")
    #     df = meta_dfs[node]
    #     # for each column in the dataframe, replace the regex issues with empty strings
    #     for col in df.columns:
    #         catcherr_logger.info(f"Formatting column: {col}")
    #         # replace \n, \r, \t with a space
    #         df[col] = df[col].replace(r"[\n\r\t]", " ", regex=True)
    #         # replace multiple spaces with a single space
    #         df[col] = df[col].replace(r" {2,}", " ", regex=True)
    #         # replace only a space with an empty string
    #         df[col] = df[col].replace(r"^\s*$", "", regex=True)
    #     meta_dfs[node] = df

    ##############
    #
    # Start Log Printout
    #
    ##############
    catcherr_logger.info("Starting log printout")
    catcherr_out_log = f"{output_file}.txt"
    with open(f"{file_dir_path}/{catcherr_out_log}", "w") as outf:

        ##############
        #
        # Pre-unique check on all nodes
        #
        ##############

        print("Checking for unique values in each node.\n----------", file=outf)
        catcherr_logger.info("Checking for unique values in each node")

        for node in dict_nodes:
            df = meta_dfs[node]
            df = df.drop_duplicates(ignore_index=True)
            meta_dfs[node] = df

        ##############
        #
        # Diagnosis clean up, remove '###(#)/# : ' from the diagnosis column
        # This can be deprecated once submitters are using the new template
        #
        ##############

        print("Cleaning up diagnosis column, removing '###(#)/(#) : ' if present.\n----------", file=outf)
        catcherr_logger.info(
            "Cleaning up diagnosis column, removing '###(#)/(#) : ' if present"
        )

        for node in dict_nodes:
            df = meta_dfs[node]
            if "diagnosis" in df.columns:
                df["diagnosis"] = df["diagnosis"].replace(
                    r"^\s*\d+(?:/\d+)?\s*:\s*", "", regex=True
                )
            meta_dfs[node] = df

        ##############
        #
        # CCDIDC-2037 TO BE USED WITH CCDI-DCC MODEL ONLY
        # Anatomic_site clean up, remove the C-codes if they exist 'c##.# : ' from the anatomic_site column.
        # Then we will use the anatomic_site_term column to fill in a new value based on the uberon_text column in the
        # anatomic_site_mapping_uberon.tsv file found in the docs folder.
        # This can be deprecated once submitters are using the new template
        #
        ##############
        ##############
        #
        # New use case for CCDIDC-2548, to be used with CCDI-DCC model only
        # Anatomic_site harmnozation based on the MCI_invalidAnatomicSiteMappings.tsv file found in the docs folder.
        # While this applies to mainly MCI data, it can be used for any data as it might clean up anatomic_site values before the uberon mapping is applied.
        #
        ##############
        
        print("Cleaning up anatomic_site based on removal of C-codes.\n----------", file=outf)
        catcherr_logger.info(
            "Cleaning up anatomic_site column, removing 'C##.# : ' if present"
        )
        for node in dict_nodes:
            df = meta_dfs[node]
            if "anatomic_site" in df.columns:
                # we have to go row by row to handle each value as some have multiple values separated by ;
                for index, row in df.iterrows():
                    anatomic_site_value = row["anatomic_site"]
                    if pd.notna(anatomic_site_value):
                        if ";" in anatomic_site_value:
                            anatomic_site_list = anatomic_site_value.split(";")
                            new_anatomic_site_list = []
                            for anatomic_site in anatomic_site_list:
                                new_anatomic_site = re.sub(
                                    r"^\s*[cC]\d{1,2}(?:\.\d)?\s*:\s*",
                                    "",
                                    anatomic_site,
                                )
                                new_anatomic_site_list.append(new_anatomic_site)
                            new_anatomic_site_value = ";".join(new_anatomic_site_list)
                            df.at[index, "anatomic_site"] = new_anatomic_site_value
                        else:
                            new_anatomic_site = re.sub(
                                r"^\s*[cC]\d{1,2}(?:\.\d)?\s*:\s*",
                                "",
                                anatomic_site_value,
                            )
                            df.at[index, "anatomic_site"] = new_anatomic_site
            meta_dfs[node] = df

        ##############
        #
        # READ IN DIAGNOSIS / ANATOMIC SITE FILES
        #
        ##############

        catcherr_logger.info("Reading in diagnosis and anatomic site files.")

        # Clean up diagnosis values based on the MCI_invalidDiagnosisMappings.tsv file found in the docs folder.
        mci_invalid_diagnosis_mapping_path = (
            "docs/MCI_InvalidDiagnosisMappings.tsv"
        )
        mci_invalid_diagnosis_mapping = pd.read_csv(
            mci_invalid_diagnosis_mapping_path, sep="\t", dtype=str
        )

        # Clean up anatomic_site values based on the MCI_invalidAnatomicSiteMappings.tsv file found in the docs folder.
        mci_invalid_anatomic_site_mapping_path = (
            "docs/MCI_invalidAnatomicSiteMappings.tsv"
        )
        mci_invalid_anatomic_site_mapping = pd.read_csv(
            mci_invalid_anatomic_site_mapping_path, sep="\t", dtype=str
        )

        # read in the anatomic_site_mapping_uberon.tsv file
        anatomic_site_mapping_path = "docs/anatomic_site_mapping_uberon.tsv"
        anatomic_site_mapping = pd.read_csv(
            anatomic_site_mapping_path, sep="\t", dtype=str
        )

        # directory path to the cross-reference file
        diagnosis_mapping_path = "docs/uniqDx2Dx_cat.tsv"

        # read in the cross-reference file
        diagnosis_mapping_df = pd.read_csv(diagnosis_mapping_path, sep="\t", dtype=str)

        ##############
        #
        # MCI submitted_diagnosis to Harmonized diagnosis transformation
        #
        ##############

        print("Cleaning up diagnosis values based on MCI_InvalidDiagnosisMappings.tsv.\n----------", file=outf)

        # create mapping dictionary for submitted_diagnosis to diagnosis
        mci_invalid_diagnosis_dict = mci_invalid_diagnosis_mapping.set_index(
            "submitted_diagnosis"
        )["diagnosis"].to_dict()

        catcherr_logger.info(
            "Cleaning up diagnosis values based on MCI_InvalidDiagnosisMappings.tsv"
        )

        # Set of valid submitted diagnosis values from the cross-reference file
        valid_dx_values = set(
            diagnosis_mapping_df["diagnosis"].dropna().astype(str).str.strip()
        )

        for node in dict_nodes:
            df = meta_dfs[node]
            if "submitted_diagnosis" in df.columns and "diagnosis" in df.columns:
                for index, row in df.iterrows():
                    # Only touch cells that don't already have a diagnosis
                    if pd.notna(row["diagnosis"]) and str(row["diagnosis"]).strip() != "":
                        continue

                    submitted = row["submitted_diagnosis"]
                    submitted = "" if pd.isna(submitted) else str(submitted).strip()

                    # 1. Bad value found in MCI invalid mapping -> use the corrected value
                    mapped = mci_invalid_diagnosis_dict.get(submitted)
                    if submitted != "" and pd.notna(mapped) and str(mapped).strip() != "":
                        df.at[index, "diagnosis"] = mapped

                    # 2. Not in the MCI mapping, but found in uniqDx2Dx_cat -> carry the value over
                    elif submitted in valid_dx_values:
                        df.at[index, "diagnosis"] = submitted

                    # 3. Everything else -> Unknown
                    else:
                        df.at[index, "diagnosis"] = "Unknown"
            meta_dfs[node] = df


        ##############
        #
        # MCI Anatomic_site to Harmonized Anatomic_site transformation
        #
        ##############

        print("Cleaning up anatomic_site based on MCI_invalidAnatomicSiteMappings.tsv.\n----------", file=outf)
        
        # create mapping dictionaries for both anatomic_site and laterality
        mci_invalid_anatomic_site_dict = mci_invalid_anatomic_site_mapping.set_index(
            "submitted_anatomic_site"
        )["anatomic_site"].to_dict()

        mci_invalid_laterality_dict = mci_invalid_anatomic_site_mapping.set_index(
            "submitted_anatomic_site"
        )["laterality"].to_dict()

        catcherr_logger.info(
            "Cleaning up anatomic_site and laterality values based on MCI_invalidAnatomicSiteMappings.tsv"
        )

        for node in dict_nodes:
            df = meta_dfs[node]
            if "anatomic_site" in df.columns:
                for index, row in df.iterrows():
                    anatomic_site_value = row["anatomic_site"]
                    if pd.notna(anatomic_site_value):
                        # only apply if anatomic_site target is empty or NaN
                        existing_anatomic_site = df.at[index, "anatomic_site"] if "anatomic_site" in df.columns else None
                        if pd.notna(existing_anatomic_site) and existing_anatomic_site != "":
                            # anatomic_site already has a value — skip
                            continue

                        if ";" in anatomic_site_value:
                            anatomic_site_list = anatomic_site_value.split(";")
                            new_anatomic_site_list = []
                            new_laterality_list = []
                            for anatomic_site in anatomic_site_list:
                                new_anatomic_site = mci_invalid_anatomic_site_dict.get(
                                    anatomic_site, ""
                                )
                                new_anatomic_site_list.append(new_anatomic_site)
                                if anatomic_site in mci_invalid_laterality_dict:
                                    new_laterality = mci_invalid_laterality_dict.get(anatomic_site)
                                    if pd.notna(new_laterality):
                                        new_laterality_list.append(new_laterality)
                            df.at[index, "anatomic_site"] = ";".join(new_anatomic_site_list)
                            if new_laterality_list and "laterality" in df.columns:
                                existing_laterality = df.at[index, "laterality"]
                                if pd.isna(existing_laterality) or existing_laterality == "":
                                    df.at[index, "laterality"] = ";".join(new_laterality_list)
                        else:
                            new_anatomic_site = mci_invalid_anatomic_site_dict.get(
                                anatomic_site_value, ""
                            )
                            df.at[index, "anatomic_site"] = new_anatomic_site
                            if anatomic_site_value in mci_invalid_laterality_dict and "laterality" in df.columns:
                                new_laterality = mci_invalid_laterality_dict.get(anatomic_site_value, "")
                                existing_laterality = df.at[index, "laterality"]
                                if pd.notna(new_laterality) and (pd.isna(existing_laterality) or existing_laterality == ""):
                                    df.at[index, "laterality"] = new_laterality
            meta_dfs[node] = df

        ##############
        #
        # Anatomic_site from other systems to Harmonized Uberon Anatomic_site transformation
        #
        ##############

        print("Filling anatomic_site based on Uberon mapping.\n----------", file=outf)

        # Mapping of bad term -> uberon_text (lowercased, stripped keys)
        anatomic_site_dict = {
            str(k).strip().lower(): v
            for k, v in anatomic_site_mapping.set_index("anatomic_site_term")[
                "uberon_text"
            ].items()
        }

        # Already-valid values: lowercased form -> canonical uberon_text casing
        valid_uberon_dict = {
            str(v).strip().lower(): str(v).strip()
            for v in anatomic_site_mapping["uberon_text"].dropna()
        }

        def split_terms(value):
            if pd.isna(value):
                return []
            return [t.strip() for t in str(value).split(";") if t.strip() != ""]

        def map_anatomic_site(term):
            """Return the harmonized value, or None if the term can't be resolved."""
            key = term.strip().lower()

            # 1. Bad value that needs converting
            mapped = anatomic_site_dict.get(key)
            if pd.notna(mapped) and str(mapped).strip() != "":
                return str(mapped).strip()

            # 2. Already a valid uberon_text, just with different casing
            return valid_uberon_dict.get(key)  # None if not found

        for node in dict_nodes:
            df = meta_dfs[node]
            if "anatomic_site" in df.columns:
                has_submitted = "submitted_anatomic_site" in df.columns
                for index, row in df.iterrows():
                    resolved = []
                    needs_fallback = False

                    # Steps 1 & 2: classify what is currently in anatomic_site
                    terms = split_terms(row["anatomic_site"])
                    if not terms:
                        needs_fallback = True  # blank cell
                    for term in terms:
                        result = map_anatomic_site(term)
                        if result is None:
                            needs_fallback = True
                        else:
                            resolved.append(result)

                    # Step 3: last check, compare submitted_anatomic_site to uberon_text
                    if needs_fallback and has_submitted:
                        for term in split_terms(row["submitted_anatomic_site"]):
                            match = valid_uberon_dict.get(term.lower())
                            if match:
                                resolved.append(match)

                    # Step 4: nothing matched anywhere -> Unknown
                    if not resolved:
                        resolved = ["Unknown"]

                    # Dedupe while keeping order
                    df.at[index, "anatomic_site"] = ";".join(dict.fromkeys(resolved))
            meta_dfs[node] = df

        ##############
        #
        # Diagnosis to Diagnosis category transformation
        #
        ##############

        # This section will use information found in the diagnosis.diagnosis property and based on the cross-reference file
        # found on GitHub, it will create the diagnosis category and diagnosis classification system values.

        # Create a mapping dictionary for diagnosis to diagnosis category, with diagnosis as the key and diagnosis category as the value.
        diagnosis_mapping = diagnosis_mapping_df.set_index("diagnosis")[
            "diagnosis_category"
        ].to_dict()

        # Create a mapping dictionary for diagnosis to diagnosis classification system, with diagnosis as the key and diagnosis classification system as the value.
        diagnosis_classification_mapping = diagnosis_mapping_df.set_index("diagnosis")[
            "diagnosis_classification_system"
        ].to_dict()

        catcherr_logger.info("Transforming diagnosis to diagnosis category")
        for node in dict_nodes:
            df = meta_dfs[node]
            # for the diagnosis node
            if "diagnosis" in df.columns:
                # map the diagnosis column to the diagnosis_category column, based on the dataframe diagnosis_mapping,
                # which has the same column headers found in the df object, diagnosis and diagnosis_category.
                # Only update where diagnosis_category is null
                df["diagnosis_category"] = df.apply(
                    lambda row: (
                        diagnosis_mapping.get(row["diagnosis"], "Not Reported")
                        if pd.isna(row["diagnosis_category"])
                        else row["diagnosis_category"]
                    ),
                    axis=1,
                )
                # map the diagnosis column to the diagnosis_classification_system column, based on the dataframe diagnosis_mapping,
                # which has the same column headers found in the df object, diagnosis and diagnosis_classification_system.
                # Only update where diagnosis_classification_system is null
                df["diagnosis_classification_system"] = df.apply(
                    lambda row: (
                        diagnosis_classification_mapping.get(
                            row["diagnosis"], "Not Reported"
                        )
                        if pd.isna(row["diagnosis_classification_system"])
                        else row["diagnosis_classification_system"]
                    ),
                    axis=1,
                )
            meta_dfs[node] = df


        ##############
        #
        # Fill in sample_parent_type based on sample mapping
        #
        ##############
        print("Filling sample_parent_type based on sample mapping.\n----------", file=outf)
        # For each row in the sample node, see if there is a value in the participant.participant_id, pdx.pdx_id or cell_line.cell_line_id columns and map it to sample_parent_type property.
        for node in dict_nodes:
            df = meta_dfs[node]
            if "sample_parent_type" in df.columns and "sample_id" in df.columns:
                catcherr_logger.info(f"Filling sample_parent_type.")
                for index, row in df.iterrows():
                    if pd.notna(row["participant.participant_id"]):
                        df.at[index, "sample_parent_type"] = "participant"
                    elif pd.notna(row["pdx.pdx_id"]):
                        df.at[index, "sample_parent_type"] = "pdx"
                    elif pd.notna(row["cell_line.cell_line_id"]):
                        df.at[index, "sample_parent_type"] = "cell line"
                    else:
                        df.at[index, "sample_parent_type"] = None
                        catcherr_logger.error(f"Row {index} does not have a sample parent.")
                        print(f"ERROR: Row {index} does not have a sample parent.", file=outf)
                meta_dfs[node] = df
            else:
                pass


        ##############
        #
        # Terms and Value sets checks
        #
        ##############

        catcherr_logger.info("Checking Terms and Value Sets")
        print(
            "The following columns have controlled vocabulary on the 'Terms and Value Sets' page of the template file. If the values present do not match, they will noted and in some cases the values will be replaced:\n----------",
            file=outf,
        )

        # For newer versions of the submission template, obtain the arrays from the Dictionary tab
        if any(dict_df["Type"].str.contains("array")):
            enum_arrays = dict_df[dict_df["Type"].str.contains("array")][
                "Property"
            ].tolist()
        else:
            enum_arrays = [
                "therapeutic_agents",
                "treatment_type",
                "study_data_types",
                "morphology",
                "primary_site",
                "race",
                "diagnosis_category",
            ]

        # for each tab
        for node in dict_nodes:
            catcherr_logger.info(f"TaVS, Checking node: {node}")
            print(f"\n{node}\n----------", file=outf)
            df = meta_dfs[node]
            properties = df.columns

            # for each property
            for property in properties:
                catcherr_logger.info(f"TaVS, Checking property: {property}")
                tavs_df_prop = tavs_df[tavs_df["Value Set Name"] == property]
                # if the property is in the TaVs data frame
                if len(tavs_df_prop) > 0:
                    # if the property is not completely empty:
                    if not df[property].isna().all():
                        # if the property is an enum
                        if property in enum_arrays:
                            # reorder the array to be in alphabetical order
                            for value_pos in range(0, len(df[property])):
                                value = df[property].iloc[value_pos]
                                if pd.notna(value):
                                    if ";" in value:
                                        value = ";".join(
                                            sorted(
                                                set(value.split(";")),
                                                key=lambda s: s.casefold(),
                                            )
                                        )
                                        df[property][value_pos] = value

                            # obtain a list of value strings
                            unique_values = df[property].dropna().unique()

                            # pull out a complete list of all values in sub-arrays
                            cmplt_unique_values = []
                            for unique_value in unique_values:
                                if ";" in unique_value:
                                    unique_value_list = list(
                                        set(unique_value.split(";"))
                                    )
                                    cmplt_unique_values.extend(unique_value_list)
                                else:
                                    cmplt_unique_values.append(unique_value)
                            unique_values = cmplt_unique_values

                            # make sure list is unique
                            unique_values = list(set(unique_values))

                            if set(unique_values).issubset(set(tavs_df_prop["Term"])):
                                # if yes, then
                                print(
                                    f"\tPASS: {property}, property contains all valid values.",
                                    file=outf,
                                )
                            else:
                                # if no, then
                                # for each unique value
                                for unique_value in unique_values:
                                    if (
                                        unique_value
                                        not in tavs_df_prop["Term"].dropna().values
                                    ):
                                        print(
                                            f"\tERROR: {property} property contains a value that is not recognized: {unique_value}",
                                            file=outf,
                                        )
                                        # fix if lower cases match
                                        if (
                                            tavs_df_prop["Term"]
                                            .dropna()
                                            .str.lower()
                                            .values
                                            == unique_value.lower()
                                        ).any():
                                            new_value = tavs_df_prop[
                                                (
                                                    tavs_df_prop["Term"]
                                                    .dropna()
                                                    .str.lower()
                                                    .values
                                                    == unique_value.lower()
                                                )
                                            ]["Term"].values[0]
                                            df[property] = df[property].apply(
                                                lambda x: (
                                                    re.sub(
                                                        rf"\b{unique_value}\b",
                                                        new_value,
                                                        x,
                                                    )
                                                    if (
                                                        np.all(pd.notnull(df[property]))
                                                    )
                                                    else x
                                                )
                                            )

                                            print(
                                                f"\t\tThe value in {property} was changed: {unique_value} ---> {new_value}",
                                                file=outf,
                                            )

                        # if the property is not an enum
                        else:
                            unique_values = df[property].dropna().unique()
                            # as long as there are unique values
                            if len(unique_values) > 0:
                                # are all the values found in the TaVs terms
                                if set(unique_values).issubset(
                                    set(tavs_df_prop["Term"])
                                ):
                                    # if yes, then
                                    print(
                                        f"\tPASS: {property}, property contains all valid values.",
                                        file=outf,
                                    )
                                else:
                                    # if no, then
                                    # for each unique value, check it against the TaVs data frame
                                    for unique_value in unique_values:
                                        if (
                                            unique_value
                                            not in tavs_df_prop["Term"].dropna().values
                                        ):
                                            print(
                                                f"\tERROR: {property} property contains a value that is not recognized: {unique_value}",
                                                file=outf,
                                            )
                                            # fix if lower cases match
                                            if (
                                                tavs_df_prop["Term"]
                                                .dropna()
                                                .str.lower()
                                                .values
                                                == unique_value.lower()
                                            ).any():
                                                new_value = tavs_df_prop[
                                                    (
                                                        tavs_df_prop["Term"]
                                                        .dropna()
                                                        .str.lower()
                                                        .values
                                                        == unique_value.lower()
                                                    )
                                                ]["Term"].values[0]
                                                df[property] = df[property].replace(
                                                    unique_value, new_value
                                                )
                                                print(
                                                    f"\t\tThe value in {property} was changed: {unique_value} ---> {new_value}",
                                                    file=outf,
                                                )

        ##############
        #
        # Check and replace for non-UTF-8 characters
        #
        ##############

        print(
            "\nCertain characters (®, ™, ©) do not handle being transformed into certain file types, due to this, the following characters were changed.\n----------",
            file=outf,
        )

        non_utf_8_array = ["®", "™", "©", "–", "—"]

        catcherr_logger.info("Checking for non-UTF-8 characters")

        # check each node
        for node in dict_nodes:
            catcherr_logger.info(f"non-UTF-8, checking node: {node}")
            df = meta_dfs[node]
            # for each column
            for col in df.columns:
                # check to see if there are any non-UTF-8 characters in the column
                catcherr_logger.info(f"non-UTF-8, checking column: {col}")
                if df[col].isin(non_utf_8_array).any():
                    # only if they have an issue, then print out the node.
                    print(f"\n{node}\n----------", file=outf)
                    rows = np.where(df[col].isin(non_utf_8_array))[0]
                    for i in range(0, len(rows)):
                        print(
                            f"\tWARNING: The property, {col}, contained a non-UTF-8 character on row: {rows[i]+1}\n",
                            file=outf,
                        )

            # for each column in the dataframe, replace the non-UTF-8 characters with their UTF-8 equivalents
            df = df.map(
                lambda x: (
                    x.replace("®", "(R)")
                    .replace("™", "(TM)")
                    .replace("©", "(C)")
                    .replace("–", "-")
                    .replace("—", "-")
                    if isinstance(x, str)
                    else x
                )
            )
            meta_dfs[node] = df

        ##############
        #
        # Check and replace non-html encoded characters in URLs
        #
        ##############

        catcherr_logger.info("HTML encoding fixing")

        print(
            "\nCertain characters (comma, space) do not handle being used in HTML, due to this, the following characters were changed.\n----------",
            file=outf,
        )

        non_html_array = [" ", ",", "#"]

        non_html_array = "|".join(non_html_array)

        for node in dict_nodes:
            # for a column called file_url
            if "file_url" in meta_dfs[node].columns:
                catcherr_logger.info(f"non-html encoding, checking node: {node}")
                df = meta_dfs[node]
                # check for any of the values in the array
                if df["file_url"].str.contains(non_html_array).any():
                    # only if they have an issue, then print out the node.
                    print(f"\n{node}\n----------", file=outf)
                    rows = np.where(df["file_url"].str.contains(non_html_array))[0]
                    for i in range(0, len(rows)):
                        print(
                            f"\tWARNING: The url contained a non-HTML encoded character on row and was fixed: {rows[i]+1}\n",
                            file=outf,
                        )
                df["file_url"] = df["file_url"].map(
                    lambda x: (
                        x.replace(" ", "%20").replace(",", "%2C").replace("#", "%23")
                        if isinstance(x, str)
                        else x
                    )
                )
                meta_dfs[node] = df

        ##############
        #
        # File_access check and ACL/authz creation
        #
        ##############

        catcherr_logger.info("File access checks and ACL/authz creation")

        print(
            "\nThe following section will check the file_access values, and create derived values for acl and authz.\n----------",
            file=outf,
        )

        # LOOKUP TABLES
        # confirm required dataframes(df) are present and create look up tables for consent tracing
        # if not, log that lookups will be skipped and set a variable "missing_df" to skip lookups
        catcherr_logger.info("Creating lookup tables for consent tracing")
        if (
            "consent_group" in meta_dfs
            and "participant" in meta_dfs
            and "sample" in meta_dfs
        ):
            consent_group_df = meta_dfs["consent_group"].set_index("consent_group_id")
            participant_df = meta_dfs["participant"].set_index("participant_id")
            sample_df = meta_dfs["sample"].set_index("sample_id")
            missing_df = False
        else:
            catcherr_logger.info(
                "No participants or samples present in manifest - lookups will be skipped"
            )
            missing_df = True

        
        # multi-sample file collection
        def lookup_multi_sample_consent(node_df, node_file_id, catcherr_logger):
            """
            Traces all sample IDs associated with a file through the participant
            and consent sheets to retrieve the final consent_group_suffix values.
            
            Expects string that is ; delimited as array of samples.
            
            If the sample ID is missing or no consent groups can be found, 
            then see if list/array of PDX/cell line samples with deep_search,
            and collect any consent groups found for those samples.
            else returns an empty list.
            """
            try:
                sample_ids = node_df.loc[node_file_id, "sample.sample_id"]
                if pd.isna(sample_ids):
                    return []
                if isinstance(sample_ids, str):
                    sample_ids = sample_ids.split(";")
                else:
                    sample_ids = list(sample_ids)

                consent_suffixes = set()
                for sample_id in sample_ids:
                    if pd.isna(sample_id) or sample_id not in sample_df.index:
                        continue
                    participant_id = sample_df.loc[
                        sample_id, "participant.participant_id"
                    ]
                    if pd.isna(participant_id):
                        participant_id = deep_search(sample_id)
                    if pd.isna(participant_id) or participant_id not in participant_df.index:
                        continue
                    consent_group_id = participant_df.loc[
                        participant_id, "consent_group.consent_group_id"
                    ]
                    if pd.isna(consent_group_id) or consent_group_id not in consent_group_df.index:
                        continue
                    consent_suffixes.add(
                        consent_group_df.loc[consent_group_id, "consent_group_suffix"]
                    )
                consent_suffixes = sorted(set(consent_suffixes))

                if len(consent_suffixes) > 1:
                    return consent_suffixes
                elif len(consent_suffixes) == 1:
                    return consent_suffixes[0]
                
                return []
            except Exception as e:
                catcherr_logger.error(
                    f"Error looking up consent for file {node_file_id}: {e}"
                )
                return []
        
        # LOOK UP FUNCTION
        def lookup_consent(node_df, node_file_id, catcherr_logger):
            """
            Traces a sample id through the participant and consent sheets
            to retrieve the final consent_group_suffix.
            """
            try:
                # default look up (file ID --> sample ID --> participant ID)
                participant_id = None
                if "sample.sample_id" in node_df.columns and pd.notna(
                    node_df.loc[node_file_id, "sample.sample_id"]
                ):
                    sample_id = node_df.loc[node_file_id, "sample.sample_id"]
                    if sample_id in sample_df.index:
                        participant_id = sample_df.loc[
                            sample_id, "participant.participant_id"
                        ]

                        # in case of pdx/cell line detour (file ID --> sample ID --> pdx ID --> sample ID --> participant ID)
                        if pd.isna(participant_id):
                            # if ';' in sample_id, look up consent for all samples
                            if isinstance(sample_id, str) and ";" in sample_id:
                                return lookup_multi_sample_consent(
                                    node_df, node_file_id, catcherr_logger
                                )
                            else:
                                participant_id = deep_search(sample_id)

                # in case of radiology files (file ID --> participant ID)
                elif "participant.participant_id" in node_df.columns and pd.notna(
                    node_df.loc[node_file_id, "participant.participant_id"]
                ):
                    participant_id = node_df.loc[
                        node_file_id, "participant.participant_id"
                    ]

                # in case of study-level files in generic / clinical files (file ID --> study ID --> consent)
                elif "study.study_id" in node_df.columns and pd.notna(
                    node_df.loc[node_file_id, "study.study_id"]
                ):
                    num_consent_groups = len(consent_group_df)
                    if num_consent_groups > 1:
                        consent_suffix = consent_group_df[
                            "consent_group_suffix"
                        ].to_list()
                        return consent_suffix
                    elif num_consent_groups == 1:
                        consent_suffix = consent_group_df.iloc[0][
                            "consent_group_suffix"
                        ]
                        return consent_suffix
                    else:
                        catcherr_logger.error(
                            f"No consent groups present; cannot determine consent suffix for study-level file."
                        )
                        return None

                # resume default look up, trace the participant ID --> the consent group ID --> suffix
                consent_suffix = None
                if pd.notna(participant_id) and participant_id in participant_df.index:
                    consent_group_id = participant_df.loc[
                        participant_id, "consent_group.consent_group_id"
                    ]
                    if (
                        pd.notna(consent_group_id)
                        and consent_group_id in consent_group_df.index
                    ):
                        consent_suffix = consent_group_df.loc[
                            consent_group_id, "consent_group_suffix"
                        ]

            except Exception as e:
                catcherr_logger.error(
                    f"Error looking up consent code for file_id {node_file_id}: {e}"
                )
                consent_suffix = None

            return consent_suffix

        # DEEP SEARCH HELPER LOOP FUNCTION
        def deep_search(start_sample_id, max_attempts=10):
            """
            traces a sample id through a chain of pdx/cell_line links until the final participant_id is found.
            """
            try:
                # prepare search variables (participant will be na)
                sample_id = start_sample_id
                participant_id = sample_df.loc[sample_id, "participant.participant_id"]
                attempts = 0

                # prepare lookup tables, abort if neither df is available
                if "pdx" in meta_dfs:
                    pdx_df = meta_dfs["pdx"].set_index("pdx_id")
                if "cell_line" in meta_dfs:
                    cell_line_df = meta_dfs["cell_line"].set_index("cell_line_id")
                if not ("pdx" in meta_dfs or "cell_line" in meta_dfs):
                    return None

                # loop several times until participant id is found
                # for unusual cases with circuitous traces
                # (e.g. file -> sample -> cell_line -> sample -> PDX -> sample -> patient)
                while pd.isna(participant_id) and attempts < max_attempts:
                    attempts += 1

                    # choose pdx or cell_line node to search in
                    if "pdx.pdx_id" in sample_df.columns and pd.notna(
                        sample_df.loc[sample_id, "pdx.pdx_id"]
                    ):
                        search_key = sample_df.loc[sample_id, "pdx.pdx_id"]
                        search_node_df = pdx_df

                        # look for participant
                        participant_id = search_node_df.loc[search_key, "participant.participant_id"]

                    elif "cell_line.cell_line_id" in sample_df.columns and pd.notna(
                        sample_df.loc[sample_id, "cell_line.cell_line_id"]
                    ):
                        search_key = sample_df.loc[sample_id, "cell_line.cell_line_id"]
                        search_node_df = cell_line_df
                        # look for participant
                        participant_id = search_node_df.loc[search_key, "participant.participant_id"]

                    # abort if neither pdx nor cell line is found
                    else:
                        return None

            except Exception as e:
                print(
                    f"Error in deep_search for participant for sample_id:{start_sample_id}: {e}"
                )
                return None

            # return the participant id
            return participant_id

        # MAIN ACL/AUTHZ GENERATOR BLOCK
        # pull study_accession from study node
        if "study_accession" in meta_dfs["study"].columns:
            if "study_accession" in meta_dfs["study"].columns and meta_dfs["study"].loc[0, "study_accession"] is not pd.NA and meta_dfs["study"].loc[0, "study_accession"] != "":
                study_accession = meta_dfs["study"].loc[0, "study_accession"]
            else:
                study_accession = meta_dfs["study"]["dbgap_accession"][0]
        else:
            study_accession = meta_dfs["study"]["dbgap_accession"][0]

        # iterate through each node
        for node in dict_nodes:
            if "file_access" in meta_dfs[node].columns:
                print(f"ACL/Authz, checking node: {node}")
                df = meta_dfs[node]
                lookup_df = df.set_index(
                    f"{node}_id", drop=False
                )  # keep a lookup copy with id column
                file_id_col = f"{node}_id"

                # for each row in node, assign an acl/authz value
                for index, row in df.iterrows():
                    node_file_id = row[file_id_col]
                    file_access_value = df.at[index, "file_access"]

                    if file_access_value == "Open":
                        df.at[index, "acl"] = "['*']"
                        df.at[index, "authz"] = "['/open']"

                    elif file_access_value == "Controlled":
                        # skip if lookup dataframe missing
                        if missing_df:
                            print(
                                f"Skipping ACL/Authz update for {node_file_id} - no samples or participants in manifest for consent lookup", file=outf
                            )
                            continue

                        # get consent number
                        consent_number = lookup_consent(
                            lookup_df, node_file_id, catcherr_logger=catcherr_logger
                        )

                        # abort if consent number is missing
                        if not isinstance(
                            consent_number, list
                        ):  # single consent per file (most cases)
                            consent_missing = (
                                pd.isna(consent_number)
                                or str(consent_number).strip() == ""
                            )
                        else:  # multiple consents per file (study-level files)
                            consent_missing = len(consent_number) == 0 or any(
                                pd.isna(cn) or str(cn).strip() == ""
                                for cn in consent_number
                            )
                        if consent_missing:
                            print(
                                f"Could not determine consent for {node_file_id}; skipping ACL/Authz update.",
                                file=outf,
                            )
                            continue

                        # helper functions to format the acl/authz
                        def format_acl(suffix):
                            return f"'{study_accession}.{suffix}'"

                        def format_authz(suffix):
                            return f"'/programs/{study_accession}.{suffix}'"

                        # construct acl and authz values based on consent number
                        if isinstance(consent_number, list):
                            acl = [format_acl(cn) for cn in consent_number]
                            authz = [format_authz(cn) for cn in consent_number]
                            acl_value = "[" + ", ".join(acl) + "]"
                            authz_value = "[" + ", ".join(authz) + "]"
                        else:
                            acl_value = f"[{format_acl(consent_number)}]"
                            authz_value = f"[{format_authz(consent_number)}]"

                        # assign acl and authz values
                        df.at[index, "acl"] = acl_value
                        df.at[index, "authz"] = authz_value

                    else:
                        print(
                            f"\tERROR: The value for file_access is missing for {node} node at row {index + 1}.\n",
                            file=outf,
                        )

                meta_dfs[node] = df

        print(
            "\nFile access checks and value creation complete.\n",
            file=outf,
        )

        ##############
        #
        # File_mapping_level check
        #
        ##############
        catcherr_logger.info("File mapping level checks and value creation")

        print(
            "\nThe following section will check the file_mapping_level (fml) values, and create values when blank.\n----------",
            file=outf,
        )

        # check each node to find the acl property (it has been in study and study_admin)
        for node in dict_nodes:
            if "file_mapping_level" in meta_dfs[node].columns:
                catcherr_logger.info(f"file mapping level, checking node: {node}")
                df = meta_dfs[node]

                # empty rows
                error_index = df.index[pd.isna(df["file_mapping_level"])].tolist()

                # for each row, determine if the fml value is present and if not, determine the value
                for index, row in df.iterrows():
                    fml_value = df.at[index, "file_mapping_level"]

                    if pd.isna(fml_value):
                        for column in df.columns:
                            if "." in column and pd.notna(row[column]):
                                key_name = column
                                fml_value = str.split(key_name, sep=".")[0].capitalize()
                                df.at[index, "file_mapping_level"] = fml_value

                meta_dfs[node] = df
                print(
                    f"\n\t{node}\n\t----------\n\t\t{error_index}",
                    file=outf,
                )

        print(
            "\nFile mapping level checks and value creation complete.\n",
            file=outf,
        )

        ##############
        #
        # Fix URL paths
        #
        ##############

        catcherr_logger.info("Fixing file urls")

        print(
            "\nCheck the following url columns (file_url), to make sure the full file url is present and fix entries that are not:\n----------\n\nWARNING: If you are seeing a large number of 'ERROR: There is an unresolvable issue...', it is likely there are two or more buckets and this is the script trying and failing at checks against the other bucket for the file.",
            file=outf,
        )

        for node in dict_nodes:
            if "file_url" not in meta_dfs[node].columns:
                continue

            catcherr_logger.info(f"Fix url paths, checking node: {node}")
            df = meta_dfs[node].copy()

            # revert HTML encoding so AWS calls work correctly
            df["file_url"] = df["file_url"].map(
                lambda x: (
                    x.replace("%20", " ").replace("%2C", ",").replace("%23", "#")
                    if isinstance(x, str)
                    else x
                )
            )

            print(f"{node}\n----------", file=outf)

            # discover all unique buckets referenced in file_url
            node_urls = (
                df["file_url"]
                .dropna()
                .apply(lambda x: x.split("/")[2])
                .unique()
                .tolist()
            )

            if not node_urls:
                print(
                    "ERROR: There is not a bucket associated with this node's files.",
                    file=outf,
                )
                continue

            # ── accumulate metadata from ALL buckets before doing any lookups ─────
            s3_file_path = []
            s3_file_name = []
            s3_file_size = []

            s3_client = set_s3_session_client()

            for node_url in node_urls:
                try:
                    s3_client.head_bucket(Bucket=node_url)
                    paginator = s3_client.get_paginator("list_objects_v2")
                    for response in paginator.paginate(Bucket=node_url):
                        for obj in response.get("Contents", []):
                            # skip S3 "folder" placeholder objects (empty key or trailing slash)
                            if not obj["Key"] or obj["Key"].endswith("/"):
                                continue
                            s3_file_path.append("s3://" + node_url + "/" + obj["Key"])
                            s3_file_name.append(str(os.path.basename(obj["Key"])))  # ensure string
                            s3_file_size.append(obj["Size"])
                except ClientError as e:
                    if e.response["Error"]["Code"] == "404":
                        print(
                            f"\tBucket does not exist or is not accessible: {node_url}",
                            file=outf,
                        )

            df_bucket = pd.DataFrame(
                {
                    "file_path": s3_file_path,
                    "file_name": [str(f) for f in s3_file_name],  # ensure all values are strings
                    "file_size": s3_file_size,
                }
            )

            # guard against empty bucket — nothing to match against
            if df_bucket.empty:
                print(
                    f"\tERROR: No files found in any accessible bucket for node: {node}",
                    file=outf,
                )
                meta_dfs[node] = df
                continue

            # ── find and fix bad urls ─────────────────────────────────────────────
            bad_url_locs = (
                ~df["file_url"].isin(df_bucket["file_path"]) &
                df["file_url"].notna() &
                (df["file_url"].str.strip() != "")
            )

            for loc in df.index[bad_url_locs]:
                file_name_find = str(df.at[loc, "file_name"]).strip()
                file_size_find = df.at[loc, "file_size"]

                # skip if file_name itself is empty or NaN
                if not file_name_find or file_name_find == "nan":
                    print(f"\tERROR: Empty file_name at row {loc}, skipping.", file=outf)
                    continue

                # skip if file_size is empty or NaN
                if pd.isna(file_size_find) or str(file_size_find).strip() == "":
                    print(f"\tERROR: Empty file_size for {file_name_find} at row {loc}, skipping.", file=outf)
                    continue

                # match on name only first
                name_match_df = df_bucket[
                    df_bucket["file_name"].astype(str).str.strip() == file_name_find
                ]

                # then try to narrow down by size
                size_match_df = name_match_df[
                    name_match_df["file_size"].astype(int) == int(float(file_size_find))
                ]

                # use size match if available, otherwise fall back to name-only if unambiguous
                if len(size_match_df) == 1:
                    filtered_df = size_match_df
                elif len(size_match_df) == 0 and len(name_match_df) == 1:
                    print(f"\tWARNING: Size mismatch for {file_name_find} (manifest: {file_size_find}, bucket: {name_match_df['file_size'].values[0]}), but only one name match found, applying url.", file=outf)
                    filtered_df = name_match_df
                else:
                    filtered_df = size_match_df  # ambiguous — multiple name matches, require size to disambiguate

                if len(filtered_df) == 1:
                    new_url = filtered_df["file_path"].values[0]
                    print(f"\tWARNING: File location changed for {file_name_find}:", file=outf)
                    print(f"\t\t{df.at[loc, 'file_url']} ---> {new_url}", file=outf)
                    df.at[loc, "file_url"] = new_url
                elif len(filtered_df) == 0:
                    print(f"\tERROR: No matching file found in bucket for: {file_name_find}", file=outf)
                else:
                    print(f"\tERROR: Multiple matches found for: {file_name_find}", file=outf)
                    for _, row in filtered_df.iterrows():
                        print(f"\t\t{row['file_path']}", file=outf)

            meta_dfs[node] = df

        ##############
        #
        # Reapply HTML encoding changes without throwing errors after AWS check.
        #
        ##############

        catcherr_logger.info("Reapplying HTML encoding changes")

        for node in dict_nodes:
            # for a column called file_url
            if "file_url" in meta_dfs[node].columns:
                df = meta_dfs[node]
                # check for any of the values in the array and make changes.
                df["file_url"] = df["file_url"].map(
                    lambda x: (
                        x.replace(" ", "%20").replace(",", "%2C").replace("#", "%23")
                        if isinstance(x, str)
                        else x
                    )
                )
                meta_dfs[node] = df

        ##############
        #
        # Keep md5sum values in lower case
        #
        ##############

        catcherr_logger.info("Lowercasing md5sum values")

        for node in dict_nodes:
            if "md5sum" in meta_dfs[node].columns:
                catcherr_logger.info(f"Lowercasing md5sum, checking node: {node}")
                df = meta_dfs[node]
                df["md5sum"] = df["md5sum"].str.lower()
                meta_dfs[node] = df

        ##############
        #
        # Assign guids to files
        #
        ##############

        catcherr_logger.info("Assigning GUIDs to files")

        catcherr_logger.info(
            "The file based nodes will now have a guid assigned to each unique file"
        )

        # check each node
        for node in dict_nodes:
            catcherr_logger.info(f"Checking node: {node}")
            # if file_url exists in the node
            if "file_url" in meta_dfs[node].columns:
                catcherr_logger.info(f"GUID application, checking node: {node}")
                df = meta_dfs[node]
                # identify posistions without guids
                no_guids = df["dcf_indexd_guid"].isna()
                if no_guids.any():
                    # apply guids to files that don't have guids
                    new_guids = (
                        df[no_guids]
                        .groupby(["file_url", "md5sum"])
                        .apply(lambda x: "dg.4DFC/" + str(uuid.uuid4()))
                        .reset_index()
                        .rename(columns={0: "dcf_indexd_guid"})
                    )
                    # merge the new UUIDs back into the original dataframe but not via merge as it replaces one version over another
                    for row in range(0, len(new_guids)):
                        fuic_value = new_guids.loc[row].file_url
                        md5_value = new_guids.loc[row].md5sum
                        dig_value = new_guids.loc[row].dcf_indexd_guid

                        # locate the row position via file_url and md5sum values and then apply the guid
                        df.loc[
                            (df["file_url"] == fuic_value)
                            & (df["md5sum"] == md5_value),
                            "dcf_indexd_guid",
                        ] = dig_value

    ##############
    #
    # Replace any NaN with "" before writing output
    #
    ##############

    catcherr_logger.info("Replacing NaN values with empty strings")

    for node in dict_nodes:
        df = meta_dfs[node]
        df = df.fillna("")
        df = df.drop_duplicates(ignore_index=True)
        meta_dfs[node] = df

    ##############
    #
    # Replace any no-break space before writing output
    #
    ##############

    catcherr_logger.info("Replacing no-break spaces with regular spaces")

    def replace_no_break_space(meta_dfs: dict, dict_nodes: list[str]) -> dict:
        for node in dict_nodes:
            node_df = meta_dfs[node]
            node_df_str_cols = [
                col for col, dt in node_df.dtypes.items() if dt == object
            ]
            for col_i in node_df_str_cols:
                node_df[col_i] = node_df[col_i].str.replace("\u00a0", " ")
            meta_dfs[node] = node_df
        return meta_dfs

    meta_dfs = replace_no_break_space(meta_dfs=meta_dfs, dict_nodes=dict_nodes)

    ##############
    #
    # Write out
    #
    ##############
    catcherr_logger.info("Reordering dataframes to match template")

    def reorder_dataframe(dataframe, column_list: list, sheet_name: str, logger):
        reordered_df = pd.DataFrame(columns=column_list)
        for i in column_list:
            if i in dataframe.columns:
                reordered_df[i] = dataframe[i].tolist()
            else:
                logger.warning(f"Column {i} in sheet {sheet_name} was left empty")
        return reordered_df

    catcherr_logger.info("Writing out the CatchERR using pd.ExcelWriter")
    # save out template
    catcherr_out_file = f"{output_file}.xlsx"
    copy(src=template_path, dst=catcherr_out_file)
    with pd.ExcelWriter(
        catcherr_out_file, mode="a", engine="openpyxl", if_sheet_exists="overlay"
    ) as writer:
        # for each sheet df
        for sheet_name in meta_dfs.keys():
            sheet_df = meta_dfs[sheet_name]
            sheet_df_col = sheet_df.columns.tolist()
            template_sheet_df = pd.read_excel(template_path, sheet_name=sheet_name)
            template_sheet_col = template_sheet_df.columns.tolist()
            if sheet_df_col != template_sheet_col:
                sheet_df = reorder_dataframe(
                    dataframe=sheet_df,
                    column_list=template_sheet_col,
                    sheet_name=sheet_name,
                    logger=catcherr_logger,
                )
            else:
                pass
            sheet_df.to_excel(
                writer, sheet_name=sheet_name, index=False, header=False, startrow=1
            )

    catcherr_logger.info(
        f"Process Complete. The output file can be found here: {file_dir_path}/{catcherr_out_file}"
    )

    return (catcherr_out_file, catcherr_out_log)
