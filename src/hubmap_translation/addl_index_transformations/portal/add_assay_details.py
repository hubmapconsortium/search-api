import requests
import logging
import re
from enum import Enum

from portal_visualization.builder_factory import has_visualization

from hubmap_translation.addl_index_transformations.portal.utils import (
    _log_transformation_error,
    REQUEST_TIMEOUT
)

logger = logging.getLogger(__name__)


class CreationAction(str, Enum):
    CREATE_DATASET = 'Create Dataset Activity'
    MULTI_ASSAY_SPLIT = 'Multi-Assay Split'
    CENTRAL_PROCESS = 'Central Process'
    LAB_PROCESS = 'Lab Process'
    CREATE_PUBLICATION = 'Create Publication Activity'
    EPIC = 'External Process'


processing_type_map = {
    CreationAction.CENTRAL_PROCESS: 'hubmap',
    CreationAction.LAB_PROCESS: 'lab',
    CreationAction.EPIC: 'external',
}


def _get_assay_details(doc, transformation_resources):
    soft_assay_url = transformation_resources.get('ingest_api_soft_assay_url')
    token = transformation_resources.get('token')
    uuid = doc.get('uuid')
    dataset_type = doc.get('dataset_type')

    try:
        response = requests.get(
            f'{soft_assay_url}/{uuid}', headers={'Authorization': f'Bearer {token}'},
            timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        json = response.json()
        if not json:
            empty_error_msg = 'No soft assay information returned.'
            return {'description': dataset_type, 'vitessce-hints': ['unknown-assay'], 'error': empty_error_msg}
        return json
    except requests.exceptions.HTTPError as e:
        logger.error(e.response.text)
        raise e


def _get_assay_details_by_uuid(uuid, transformation_resources):
    soft_assay_url = transformation_resources.get('ingest_api_soft_assay_url')
    token = transformation_resources.get('token')
    try:
        response = requests.get(
            f'{soft_assay_url}/{uuid}', headers={'Authorization': f'Bearer {token}'},
            timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        json = response.json()
        return json
    except requests.exceptions.HTTPError as e:
        logger.error(e.response.text)
        raise


def _add_dataset_processing_fields(doc):
    if processing_type := processing_type_map.get(doc['creation_action']):
        doc['processing'] = 'processed'
        doc['processing_type'] = processing_type
    else:
        doc['processing'] = 'raw'


def _is_component_dataset(doc):
    if 'creation_action' in doc and doc['creation_action'] == CreationAction.MULTI_ASSAY_SPLIT:
        return True
    return False


def _add_multi_assay_fields(doc, assay_details):
    if _is_component_dataset(doc):
        doc['assay_modality'] = 'multiple'
        doc['is_component'] = True
        return

    if assay_details.get('is-multi-assay', False):
        doc['assay_modality'] = 'multiple'
        creation_action = doc.get('creation_action', None)
        if creation_action in [CreationAction.CREATE_DATASET, CreationAction.CENTRAL_PROCESS]:
            doc['is_component'] = False
        else:
            error_msg = f"Unexpected creation_action={creation_action}. is_component will not be set."
            _log_transformation_error(doc, error_msg)
        return

    doc['assay_modality'] = 'single'


def _add_dataset_categories(doc, assay_details):
    if doc['entity_type'] == 'Dataset':
        creation_action = doc.get('creation_action')
        if not creation_action:
            error_msg = "Creation action undefined."
            _log_transformation_error(doc, error_msg)
            return

        if creation_action not in {enum.value for enum in CreationAction}:
            error_msg = f"Unrecognized creation action, {creation_action}."
            _log_transformation_error(doc, error_msg)
            return

        _add_dataset_processing_fields(doc)
        _add_multi_assay_fields(doc, assay_details)


def _get_descendants(doc, transformation_resources):
    descendants_url = transformation_resources.get(
        'descendants_url')
    token = transformation_resources.get('token')
    uuid = doc.get('uuid')

    try:
        response = requests.get(
            f'{descendants_url}/{uuid}', headers={'Authorization': f'Bearer {token}'},
            timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.HTTPError as e:
        logger.error(e.response.text)
        raise


def _get_parents(doc, transformation_resources):
    parents_url = transformation_resources.get(
        'parents_url')
    token = transformation_resources.get('token')
    uuid = doc.get('uuid')

    try:
        response = requests.get(
            f'{parents_url}/{uuid}', headers={'Authorization': f'Bearer {token}'},
            timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.HTTPError as e:
        logger.error(e.response.text)
        raise


# Returns an array of all parent datasets, or an empty array if there are no parent datasets or if the parents endpoint is unavailable.
def _get_parent_datasets(doc, transformation_resources):
    parents = _get_parents(doc, transformation_resources)
    datasets = [parent for parent in parents if parent.get('entity_type') == 'Dataset']
    return datasets


def _add_pipeline(doc, assay_details):
    if pipeline := assay_details.get('pipeline-shorthand'):
        doc['pipeline'] = pipeline
    #  pipeline-shorthand is not returned for EPICs.
    elif doc.get('processing_type') == 'external':
        doc['pipeline'] = assay_details.get('description')
    #  pipeline-shorthand is not returned for Image Pyramids.
    elif set(['pyramid', 'is_image']).issubset(set(assay_details.get('vitessce-hints'))):
        doc['pipeline'] = 'Image Pyramid'
    # Fallback to get pipeline in the dataset_type's brackets.
    elif pipeline := re.search("(?<=\\[)[^][]*(?=])", doc.get('dataset_type', '')):
        doc['pipeline'] = pipeline.group()


def _set_soft_assaytype(doc, assay_details):
    if soft_assaytype := assay_details.get('assaytype'):
        doc['soft_assaytype'] = soft_assaytype
    doc['assay_display_name'] = [assay_details.get('description')]
    # Remove once the portal-ui has transitioned to use assay_display_name.
    doc['mapped_data_types'] = [assay_details.get('description')]
    doc['vitessce-hints'] = assay_details.get('vitessce-hints')


def add_assay_details(doc, transformation_resources):
    """
    For datasets, add assay details and derived fields to the document, including:
    - dataset categories (raw vs processed, single vs multi-assay)
    - pipeline
    - soft assay type (e.g. scRNA-seq, CODEX, etc.) and assay display name

    These are added to the passed `doc` in-place.

    Then, determine if the dataset is visualizable by portal-visualization based on its assay details and those of its descendants and parents.

    Non-dataset entities do not have assay details and are skipped.
    """
    if 'dataset_type' in doc:
        assay_details = _get_assay_details(doc, transformation_resources)

        doc['raw_dataset_type'] = re.sub(
            "\\[(.*?)\\]", '', doc.get('dataset_type', '')).rstrip()

        _add_dataset_categories(doc, assay_details)
        _add_pipeline(doc, assay_details)
        _set_soft_assaytype(doc, assay_details)

        error_msg = assay_details.get('error')
        if error_msg:
            _log_transformation_error(doc, error_msg)

        def get_assay_type_for_viz(doc):
            return assay_details

        # Check if the doc's 'visualization' is already set to True
        if doc.get('visualization') is True:
            return

        # Check if the main entity can be visualized by portal-visualization.
        doc['visualization'] = has_visualization(doc, get_assay_type_for_viz)

        # Set the 'spatial' field for search based off of the presence of the 'spatial' hint
        if ('spatial' in assay_details.get('vitessce-hints', [])):
            doc['spatial'] = True

        if not doc['visualization']:
            # If an entity doesn't have a visualization,
            # check its descendants for a supporting image pyramid.
            parent_uuid = doc.get('uuid')
            descendants = _get_descendants(doc, transformation_resources)

            # Define a function to get the assay details by UUID only to handle parent uuid case
            def get_assay_type_for_descendants(descendant):
                try:
                    uuid = descendant.get('uuid')
                except AttributeError:
                    uuid = descendant
                return _get_assay_details_by_uuid(uuid, transformation_resources)

            # The translator has already limited doc['descendants'] to what the target index may show
            # (public doc: is_public() descendants only), so only those can make this doc visualizable.
            indexed_uuids = {d.get('uuid') for d in doc.get('descendants', [])}
            # Filter any unpublished/non-QA descendants, multi-assay splits,
            # and descendants not visible in the target index
            descendants = [descendant for descendant in descendants if [
                'Published', 'QA', 'Approval', 'Retracted'].count(descendant.get('status')) > 0
                and descendant.get('creation_action') != CreationAction.MULTI_ASSAY_SPLIT
                and descendant.get('uuid') in indexed_uuids]
            # Sort by the descendant's last modified timestamp, descending
            descendants.sort(
                key=lambda x: x['last_modified_timestamp'],
                reverse=True)
            # If any remaining descendants have visualization data, set the parent's visualization to True
            for descendant in descendants:
                # Even though the descendant doc gets dropped, the soft assay information is necessary for portal-visualization.
                soft_assay_info = get_assay_type_for_descendants(descendant)
                _set_soft_assaytype(descendant, soft_assay_info)
                if has_visualization(descendant, get_assay_type_for_descendants, parent_uuid):
                    doc['visualization'] = True
                    return

        # If it's still not visualizable, check if it requires a parent dataset to be visualizable
        # (e.g. for image pyramids and segmentation masks)
        if not doc['visualization']:
            parent_datasets = _get_parent_datasets(doc, transformation_resources)
            for parent in parent_datasets:
                parent_assay_info = get_assay_type_for_viz(parent)

                _set_soft_assaytype(parent, parent_assay_info)

                if has_visualization(doc, get_assay_type_for_viz, parent):
                    doc['visualization'] = True
                    break
