import os
from datetime import datetime

from irods.column import Criterion, Like
from irods.models import Collection, DataObject, DataObjectMeta
from irods.query import Query
from irods.session import iRODSSession

MANGO_FLOW_MONITOR_QUERY_LIMIT = os.getenv("MANGO_FLOW_MONITOR_QUERY_LIMIT", 100000)


def get_modified_data_object_paths(
    session: iRODSSession,
    subtree: str,
    modified_since: datetime | None = None,
    max_age: datetime | None = None,
    modified_mode="data_object",
    use_creation_time: bool = False
):
    """
    modified_since must be a datetime.datetime object with TZ set to UTC, as the datime values stored in iRODS are always in UTC
    modified_mode : "data_object", "metadata"
    The value "any" will be added later as it requires iRODS >=4.3.2 and PRC >=2.0.2 to be run efficiently
    """

    objects = [Collection.name, DataObject.name]

    filters = []
    # only data objects, also avoid the duplicates in the result
    filters += [Criterion("=", DataObject.replica_number, 0)]
    filters += [Like(Collection.name, f"{subtree}%")]
    time_variable = DataObject.create_time if use_creation_time else DataObject.modify_time

    if modified_since:
        if modified_mode == "data_object":
            filters += [Criterion(">=", time_variable, modified_since)]
        if modified_mode == "metadata":
            filters += [Criterion(">=", DataObjectMeta.modify_time, modified_since)]

    if max_age:
        if modified_mode == "data_object":
            filters += [Criterion("<=", time_variable, max_age)]
        if modified_mode == "metadata":
            filters += [Criterion("<=", DataObjectMeta.modify_time, max_age)]

    query = Query(session, *objects).filter(*filters).limit(MANGO_FLOW_MONITOR_QUERY_LIMIT)
    try:
        results = []
        result = query.execute()
        for r in result:
            results.append(f"{r[Collection.name]}/{r[DataObject.name]}")
    except Exception as e:
        results = []
    return results


def search_items_via_metadata(
    irods_session: iRODSSession,
    subtree_path=None,
    collection=None,
    data_object=None,
    metadata: list = [],
) -> list:
    pass


def get_modified_collection_paths(
    session: iRODSSession,
    subtree: str,
    modified_since: datetime | None = None,
    max_age: datetime | None = None,
    use_creation_time: bool = False
):
    """
    modified_since must be a datetime.datetime object with TZ set to UTC, as the datime values stored in iRODS are always in UTC
    modified_mode : "data_object", "metadata"
    The value "any" will be added later as it requires iRODS >=4.3.2 and PRC >=2.0.2 to be run efficiently
    """

    objects = [Collection.name]

    filters = []
    # only data objects, also avoid the duplicates in the result
    filters += [Like(Collection.name, f"{subtree}%")]
    time_variable = Collection.create_time if use_creation_time else Collection.modify_time
    if modified_since:
        filters += [Criterion(">=", time_variable, modified_since)]
    if max_age:
        filters += [Criterion("<=", time_variable, max_age)]

    query = (
        Query(session, *objects).filter(*filters).limit(MANGO_FLOW_MONITOR_QUERY_LIMIT)
    )
    try:
        results = []
        result = query.execute()
        for r in result:
            results.append(f"{r[Collection.name]}")
    except Exception as e:
        results = []
    return results
