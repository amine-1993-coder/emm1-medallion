"""Real column names of the E-MM1 CSVs, in one place.

Run `python -m pipeline.inspect_headers` first: it prints the header and the
first rows of every CSV and writes contracts/observed_headers.md. If a name
below differs from what the files contain, change it here only; every SQL
script is generated from these names.
"""

# E-MM1:100M  nn_k/data_groups.csv
NN_TEXT_ID = "encord_text_id"
NN_IMAGE_ID = "encord_image_id"
NN_POINTS_ID = "encord_points_id"

# infos/*.csv (both splits)
TEXT_ID = "encord_text_id"
CAPTION = "caption"
IMAGE_ID = "encord_image_id"
POINTS_ID = "encord_points_id"
SOURCE_DATASET = "source_dataset"
DATASET_LICENSE = "dataset_license"
FILE_NAME = "file_name"
FILE_ID = "file_id"  # the item's id/URL in its source dataset (used to match the two splits)
SAVE_FOLDER = "save_folder"

# E-MM1:1M  triplets.csv  (observed order: encord_text_id, annotated_modality,
# paired_modality, encord_annotated_id, encord_paired_id, annotation)
T_TEXT_ID = "encord_text_id"
T_PAIRED_MODALITY = "paired_modality"
T_ANNOTATED_MODALITY = "annotated_modality"
T_PAIRED_ID = "encord_paired_id"
T_ANNOTATED_ID = "encord_annotated_id"
T_ANNOTATION = "annotation"

# E-MM1:1M  annotation_mapping.csv. Observed header: annotation,annotation-numeric
# (the label is in "annotation", the code in "annotation-numeric"; code 3 is
# labelled "No Match" in annotation_mapping.csv, often called "Bad Match").
MAP_CODE = "annotation-numeric"
MAP_LABEL = "annotation"

KNOWN_SAVE_FOLDERS = ("e-mm1_100m_only", "e-mm1_1m_only", "shared")
