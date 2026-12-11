"""Shared Neo4j-to-RDF projection for CatMapper public linked data."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date
from pathlib import Path
from urllib.parse import quote, urlsplit

from rdflib import BNode, Graph, Literal, Namespace, RDF, RDFS, URIRef
from rdflib.namespace import DCAT, DCTERMS, OWL, PROV, SKOS, XSD

from .utils import getDriver, getQuery
from .assertion_index import assertion_digest, lookup_assertion, remember_assertions
from .assertion_identity import assertion_token, validate_collision_groups
from .event_types import parent_context_entries


ONTOLOGY_VERSION = "2026.12.11"
ONTOLOGY_IRI = "https://catmapper.org/ontology/catmapper"
CONTEXT_IRI = "https://catmapper.org/contexts/catmapper"
RESOURCE_BASE = "https://catmapper.org"
CAT = Namespace(f"{ONTOLOGY_IRI}#")
GEO = Namespace("http://www.opengis.net/ont/geosparql#")
DCAT_VERSION = URIRef("http://www.w3.org/ns/dcat#version")
MAX_ASSERTIONS_PER_RESPONSE = 500
MAX_HIERARCHY_LINKS = 500

DATABASES = {
    "sociomap": CAT.SocioMap,
    "archamap": CAT.ArchaMap,
}

STRUCTURAL_LABELS = {
    "CATEGORY",
    "DATASET",
    "DELETED",
    "MERGING",
    "STACK",
    "VARIABLE",
}

INTERNAL_LABELS = frozenset({
    "ALL NODES", "ANY DOMAIN", "CATEGORY", "DELETED", "DISTRICT", "LABEL",
    "LOG", "METADATA", "PROPERTY", "TRANSLATION", "USER", "VECTOR",
})
LANGUOID_LABELS = frozenset({"DIALECT", "FAMILY", "LANGUAGE", "LANGUOID"})
EVENT_TYPES = {
    "HIERARCHY": CAT.HierarchyEventType,
    "FOLLOWS": CAT.FollowsEventType,
    "SPLIT": CAT.SplitEventType,
    "MERGED": CAT.MergedEventType,
    "SPLITMERGE": CAT.SplitMergeEventType,
}

CONTEXT_PROPERTIES = {
    "country": CAT.geographicContext,
    "district": CAT.geographicContext,
    "parent": CAT.contextConcept,
    "language": CAT.contextConcept,
    "religion": CAT.contextConcept,
    "occupation": CAT.contextConcept,
    "polity": CAT.contextConcept,
    "variable": CAT.variableContext,
    "period": CAT.contextConcept,
    "culture": CAT.contextConcept,
}

CONTAINS_EVENT_TYPE_PREDICATES = {
    "FOLLOWS": CAT.followsConcept,
    "SPLIT": CAT.splitIntoConcept,
    "MERGED": CAT.mergedWithConcept,
    "SPLITMERGE": CAT.transformedWithConcept,
}

_SAFE_CATALOG_ID = re.compile(r"^[A-Za-z0-9._~-]+$")
_INTEGER = re.compile(r"^[+-]?[0-9]+$")
_GEOJSON_GEOMETRY_TYPES = {
    "Point",
    "MultiPoint",
    "LineString",
    "MultiLineString",
    "Polygon",
    "MultiPolygon",
}


NODE_QUERY = """
MATCH (n {CMID: $cmid})
WHERE n:CATEGORY OR n:DATASET OR n:DELETED
OPTIONAL MATCH (n:DELETED)-[:IS]->(replacement)
RETURN labels(n) AS labels,
       n.CMID AS cmid,
       n.CMName AS name,
       n.names AS names,
       n.description AS description,
       n.DatasetCitation AS datasetCitation,
       n.DatasetLocation AS datasetLocation,
       n.DatasetScope AS datasetScope,
       n.DatasetVersion AS datasetVersion,
       n.ApplicableYears AS applicableYears,
       n.Note AS note,
       n.shortName AS shortName,
       n.yearPublished AS yearPublished,
       n.District AS district,
       n.Subdistrict AS subdistrict,
       n.parent AS parent,
       n.recordStart AS coverageStart,
       n.recordEnd AS coverageEnd,
       n.Unit AS unitOfObservation,
       n.glottocode AS glottocode,
       n.ISO2 AS iso2,
       n.ISO3 AS iso3,
       n.ISONumeric AS isoNumeric,
       replacement.CMID AS replacementCmid
LIMIT 2
"""

ASSERTION_QUERY = """
MATCH (d:DATASET)-[r:USES]->(c:CATEGORY)
WHERE d.CMID = $cmid OR c.CMID = $cmid
RETURN d.CMID AS datasetCmid,
       c.CMID AS conceptCmid,
       r.Key AS key,
       r.Name AS sourceName,
       properties(r)['categoryType'] AS categoryType,
       properties(r)['comment'] AS comment,
       properties(r)['descriptor'] AS descriptor,
       properties(r)['url'] AS sourceUrl,
       properties(r)['recordStart'] AS recordStart,
       properties(r)['recordEnd'] AS recordEnd,
       properties(r)['yearStart'] AS yearStart,
       properties(r)['yearEnd'] AS yearEnd,
       properties(r)['Dataset'] AS sourceDatasets,
       CASE WHEN EXISTS {
           MATCH (scheme:LABEL {CMName: r.label})
       } THEN r.label END AS sourceDomain,
       properties(r)['country'] AS country,
       properties(r)['district'] AS district,
       properties(r)['parent'] AS parent,
       properties(r)['parentContext'] AS parentContext,
       properties(r)['language'] AS language,
       properties(r)['religion'] AS religion,
       properties(r)['occupation'] AS occupation,
       properties(r)['polity'] AS polity,
       properties(r)['variable'] AS variable,
       properties(r)['period'] AS period,
       properties(r)['culture'] AS culture,
       properties(r)['geoCoords'] AS geoCoords,
       properties(r)['geoPolygon'] AS geoPolygon,
       properties(r)['assertionId'] AS assertionId,
       r.logID AS stableDiscriminator
ORDER BY datasetCmid, key, conceptCmid,
         coalesce(properties(r)['assertionId'], apoc.convert.toJson(r.logID), '')
SKIP $offset
LIMIT $limit
"""

ASSERTION_LOOKUP_QUERY = ASSERTION_QUERY.replace(
    "WHERE d.CMID = $cmid OR c.CMID = $cmid",
    "WHERE d.CMID = $datasetCmid AND c.CMID = $conceptCmid AND r.Key = $key",
).replace("SKIP $offset\nLIMIT $limit", "")

COLLISION_QUERY = """
MATCH (d:DATASET)-[r:USES]->(c:CATEGORY)
WHERE d.CMID = $cmid OR c.CMID = $cmid
WITH d.CMID AS datasetCmid, r.Key AS key, c.CMID AS conceptCmid, count(r) AS multiplicity,
     collect({assertionId: properties(r)['assertionId'], stableDiscriminator: r.logID}) AS identities
WHERE multiplicity > 1
RETURN datasetCmid, key, conceptCmid, multiplicity, identities
"""

HIERARCHY_QUERY = """
MATCH (n:CATEGORY {CMID: $cmid})
OPTIONAL MATCH (n)-[outRel:CONTAINS]->(child:CATEGORY)
WITH n, collect({direction: 'out', otherCmid: child.CMID,
                 sourceLabels: labels(n), targetLabels: labels(child),
                 eventType: outRel.eventType, eventDate: outRel.eventDate}) AS outgoing
OPTIONAL MATCH (parent:CATEGORY)-[inRel:CONTAINS]->(n)
WITH outgoing, collect({direction: 'in', otherCmid: parent.CMID,
                        sourceLabels: labels(parent), targetLabels: labels(n),
                        eventType: inRel.eventType, eventDate: inRel.eventDate}) AS incoming
RETURN outgoing + incoming AS links
"""

DOMAIN_SCHEME_QUERY = """
MATCH (label:LABEL)
WHERE toLower(label.CMName) = $slug
RETURN label.CMName AS label, label.groupLabel AS groupLabel,
       label.displayName AS displayName, label.wikidataQID AS wikidataQID
LIMIT 2
"""

PUBLIC_RESOURCE_PAGE_QUERY = """
MATCH (n)
WHERE (n:CATEGORY OR n:DATASET OR n:DELETED)
  AND n.CMID IS NOT NULL
  AND n.CMID > $after
RETURN n.CMID AS cmid, labels(n) AS labels
ORDER BY n.CMID
LIMIT $limit
"""


class LinkedDataError(Exception):
    """Base class for safe linked-data projection failures."""


class ResourceNotFound(LinkedDataError):
    pass


class MalformedPublicResource(LinkedDataError):
    pass


def normalize_database(database: str) -> str:
    normalized = str(database or "").strip().lower()
    if normalized not in DATABASES:
        raise ValueError("Invalid database. Use 'sociomap' or 'archamap'.")
    return normalized


def canonical_resource_iri(database: str, cmid: str) -> URIRef:
    database = normalize_database(database)
    cmid = str(cmid or "").strip()
    if not cmid or not _SAFE_CATALOG_ID.fullmatch(cmid):
        raise MalformedPublicResource("Resource has an invalid public CMID.")
    return URIRef(f"{RESOURCE_BASE}/{database}/{cmid}")


def domain_scheme_iri(database: str, label: str) -> URIRef:
    database = normalize_database(database)
    slug = quote(str(label).strip().lower(), safe="-._~")
    return URIRef(f"{RESOURCE_BASE}/{database}/scheme/{slug}")


def _as_values(value):
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        values = value
    else:
        values = [value]
    result = []
    seen = set()
    for item in values:
        text = str(item).strip()
        if text and text not in seen:
            seen.add(text)
            result.append(text)
    return result


def _normalized_event_types(value):
    return [event_type.upper() for event_type in _as_values(value)]


def _add_text(graph, subject, predicate, value, *, lang=None):
    for text in _as_values(value):
        graph.add((subject, predicate, Literal(text, lang=lang)))


def _add_integer(graph, subject, predicate, value):
    values = _as_values(value)
    if len(values) != 1 or not _INTEGER.fullmatch(values[0]):
        return
    graph.add((subject, predicate, Literal(int(values[0]), datatype=XSD.integer)))


def _http_url(text):
    if re.search(r'[\s<>"{}|\\^\x60\x00-\x1f\x7f]', text):
        return False
    try:
        url = urlsplit(text)
        return url.scheme in {"http", "https"} and bool(url.hostname) and url.username is None
    except ValueError:
        return False


def _coverage_date(text):
    if re.fullmatch(r"[0-9]{4}(?:-(?:0[1-9]|1[0-2]))?", text) and text[:4] != "0000":
        return Literal(text, datatype=XSD.gYear if len(text) == 4 else XSD.gYearMonth)
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", text):
        try:
            return Literal(date.fromisoformat(text))
        except ValueError:
            pass
    return None


def _add_dataset_metadata(graph, database, subject, record):
    for text in _as_values(record.get("datasetLocation")):
        if _http_url(text):
            graph.add((subject, DCAT.landingPage, URIRef(text)))
        else:
            graph.add((subject, CAT.datasetLocationText, Literal(text)))
    for text in _as_values(record.get("datasetScope")):
        if text.casefold() in {"people", "persons", "individuals", "objects", "households"}:
            graph.add((subject, CAT.unitOfObservation, Literal(text)))
        else:
            coverage = BNode()
            graph.add((subject, DCTERMS.coverage, coverage))
            graph.add((coverage, RDFS.label, Literal(text)))
    _add_text(graph, subject, DCAT_VERSION, record.get("datasetVersion"))
    _add_text(graph, subject, CAT.unitOfObservation, record.get("unitOfObservation"))
    _add_text(graph, subject, DCTERMS.temporal, record.get("applicableYears"))
    period = BNode()
    has_endpoint = False
    for field, predicate, text_predicate in (
        ("coverageStart", DCAT.startDate, CAT.coverageStartText),
        ("coverageEnd", DCAT.endDate, CAT.coverageEndText),
    ):
        for text in _as_values(record.get(field)):
            value = _coverage_date(text)
            if value is None:
                graph.add((subject, text_predicate, Literal(text)))
            else:
                graph.add((period, predicate, value))
                has_endpoint = True
    if has_endpoint:
        graph.add((subject, DCTERMS.temporal, period))
        graph.add((period, RDF.type, DCTERMS.PeriodOfTime))

    dataset_prefix = "AD" if database == "archamap" else "SD"
    concept_prefix = "AM" if database == "archamap" else "SM"
    for field in ("district", "subdistrict"):
        for value in _as_values(record.get(field)):
            if re.fullmatch(f"{concept_prefix}[0-9]+", value):
                graph.add((subject, DCTERMS.spatial, canonical_resource_iri(database, value)))
            elif field == "subdistrict":
                graph.add((subject, CAT.subdistrictText, Literal(value)))
    for cmid in _as_values(record.get("parent")):
        if re.fullmatch(f"{dataset_prefix}[0-9]+", cmid) and cmid != record.get("cmid"):
            graph.add((subject, DCTERMS.isPartOf, canonical_resource_iri(database, cmid)))


def _add_identifiers(graph, database, subject, record, labels):
    if "ADM0" in labels and not (database == "sociomap" and labels & LANGUOID_LABELS):
        fields = (
            ("iso2", CAT.iso3166Alpha2, r"[A-Z]{2}"),
            ("iso3", CAT.iso3166Alpha3, r"[A-Z]{3}"),
            ("isoNumeric", CAT.iso3166Numeric, r"[0-9]{3}"),
        )
    elif database == "sociomap" and labels & LANGUOID_LABELS:
        fields = (("iso3", CAT.iso639Alpha3, r"[a-z]{3}"),)
        for code in _as_values(record.get("glottocode")):
            if re.fullmatch(r"[a-z0-9]{4}[0-9]{4}", code):
                graph.add((subject, CAT.glottocode, Literal(code)))
                graph.add((subject, SKOS.exactMatch, URIRef(f"https://glottolog.org/resource/languoid/id/{code}")))
    else:
        return
    for field, predicate, pattern in fields:
        for value in _as_values(record.get(field)):
            if re.fullmatch(pattern, value):
                graph.add((subject, predicate, Literal(value)))


def _add_event_description(graph, assertion, parent, child, kind, event_date):
    if kind not in EVENT_TYPES:
        return
    text = str(event_date).strip() if event_date is not None else ""
    if text.upper() == "NULL":
        text = ""
    digest = hashlib.sha256(json.dumps([assertion, parent, child, kind, text]).encode()).hexdigest()
    event = BNode(f"context{digest}")
    graph.add((event, RDF.type, CAT.ContextEvent))
    graph.add((event, CAT.contextParent, parent))
    graph.add((event, CAT.contextChild, child))
    graph.add((event, CAT.contextEventType, EVENT_TYPES[kind]))
    if text:
        graph.add((event, CAT.eventDateText, Literal(text)))
    if assertion is not None:
        graph.add((assertion, CAT.hasContextEvent, event))
        graph.add((event, PROV.wasDerivedFrom, assertion))


def _add_parent_context(graph, database, assertion, concept, value):
    entries = []
    for item in value if isinstance(value, list) else [value]:
        if isinstance(item, str) and re.fullmatch(r"(?:AM|SM)[0-9]+", item.strip()):
            entries.append({"parent": item.strip()})
        else:
            try:
                entries.extend(parent_context_entries(item))
            except ValueError:
                continue
    prefix = "AM" if database == "archamap" else "SM"
    for entry in entries:
        parent_cmid = str(entry.get("parent") or "").strip()
        if not re.fullmatch(f"{prefix}[0-9]+", parent_cmid):
            continue
        parent = canonical_resource_iri(database, parent_cmid)
        graph.add((assertion, CAT.parentContextConcept, parent))
        kind = str(entry.get("eventType") or "").strip().upper()
        _add_event_description(graph, assertion, parent, concept, kind, entry.get("eventDate"))


def _bind_namespaces(graph: Graph) -> None:
    graph.bind("cat", CAT)
    graph.bind("dcat", DCAT)
    graph.bind("dcterms", DCTERMS)
    graph.bind("geo", GEO)
    graph.bind("owl", OWL)
    graph.bind("prov", PROV)
    graph.bind("skos", SKOS)
    graph.bind("xsd", XSD)


def _identity_tuple(assertion):
    return (
        str(assertion.get("database") or ""),
        str(assertion.get("datasetCmid") or ""),
        str(assertion.get("key") or ""),
        str(assertion.get("conceptCmid") or ""),
    )


def assertion_iri(assertion, multiplicity=1) -> URIRef:
    parts = _identity_tuple(assertion)
    if any(not part.strip() for part in parts):
        raise MalformedPublicResource("USES assertion is missing dataset, key, or concept identity.")
    base_digest = assertion_digest(*parts)
    suffix = ""
    if int(multiplicity or 1) > 1:
        try:
            suffix = "-" + assertion_token(assertion)
        except ValueError as exc:
            raise MalformedPublicResource(str(exc)) from exc
    return URIRef(f"{RESOURCE_BASE}/{parts[0]}/assertion/uses/{base_digest}{suffix}")


def geometry_iri(database: str, assertion, geometry_key: str, *, assertion_uri=None) -> URIRef:
    assertion_id = str(assertion_uri or assertion_iri(
        {**dict(assertion), "database": normalize_database(database)})).rsplit("/", 1)[-1]
    digest = hashlib.sha256(str(geometry_key).encode("utf-8")).hexdigest()[:24]
    return URIRef(f"{RESOURCE_BASE}/{normalize_database(database)}/geometry/uses/{assertion_id}/{digest}")


def _valid_geojson_geometry(value):
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return None
    elif isinstance(value, dict):
        parsed = value
    else:
        return None
    if parsed.get("type") not in _GEOJSON_GEOMETRY_TYPES:
        return None
    if "coordinates" not in parsed:
        return None
    return parsed


def _canonical_geojson_literal(value):
    parsed = _valid_geojson_geometry(value)
    if parsed is None:
        return None
    return json.dumps(parsed, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _semantic_contains_allowed(database, source_labels, target_labels):
    source = set(source_labels or [])
    target = set(target_labels or [])
    if database == "sociomap":
        if "ETHNICITY" in source and "ETHNICITY" in target:
            return True
        ranks = ["FAMILY", "LANGUAGE", "DIALECT"]
    else:
        if "PERIOD" in source and "PERIOD" in target:
            return True
        ranks = ["FAMILY", "GENUS", "SPECIES", "SUBSPECIES"]
    source_rank = next((i for i, rank in enumerate(ranks) if rank in source), None)
    target_rank = next((i for i, rank in enumerate(ranks) if rank in target), None)
    return source_rank is not None and target_rank is not None and source_rank < target_rank


def _add_contains_event_type_triples(graph, database, source, target, row):
    event_types = _normalized_event_types(row.get("eventType"))
    if (
        (not event_types or "HIERARCHY" in event_types)
        and _semantic_contains_allowed(database, row.get("sourceLabels"), row.get("targetLabels"))
    ):
        graph.add((source, CAT.containsConcept, target))
    for event_type in event_types:
        predicate = CONTAINS_EVENT_TYPE_PREDICATES.get(event_type)
        if predicate is not None:
            graph.add((source, predicate, target))
    # Derived CONTAINS fields are positional. Preserve repeated event types
    # and null placeholders when pairing dates with their types.
    raw_types = row.get("eventType")
    raw_dates = row.get("eventDate")
    types = raw_types if isinstance(raw_types, (list, tuple)) else [raw_types]
    dates = raw_dates if isinstance(raw_dates, (list, tuple)) else [raw_dates]
    if len(types) == len(dates):
        for kind, event_date in zip(types, dates):
            if event_date is not None and str(event_date).strip().upper() not in {"", "NULL"}:
                _add_event_description(graph, None, source, target, str(kind or "").strip().upper(), event_date)


def _add_assertion(graph, database, row, multiplicities):
    row = dict(row)
    row["database"] = database
    identity = (
        str(row.get("datasetCmid") or ""),
        str(row.get("key") or ""),
        str(row.get("conceptCmid") or ""),
    )
    assertion = assertion_iri(row, multiplicities.get(identity, 1))
    dataset = canonical_resource_iri(database, row.get("datasetCmid"))
    concept = canonical_resource_iri(database, row.get("conceptCmid"))

    graph.add((assertion, RDF.type, CAT.DatasetAssertion))
    graph.add((assertion, RDF.type, GEO.Feature))
    graph.add((assertion, CAT.assertionDataset, dataset))
    graph.add((assertion, CAT.assertionConcept, concept))
    graph.add((dataset, CAT.hasDatasetAssertion, assertion))
    graph.add((assertion, CAT.key, Literal(str(row["key"]))))
    graph.add((assertion, CAT.projectionOntologyVersion, Literal(ONTOLOGY_VERSION)))

    _add_text(graph, assertion, CAT.sourceName, row.get("sourceName"))
    _add_text(graph, assertion, CAT.categoryType, row.get("categoryType"))
    _add_text(graph, assertion, CAT.comment, row.get("comment"))
    _add_text(graph, assertion, CAT.descriptor, row.get("descriptor"))
    _add_text(graph, assertion, CAT.sourceUrl, row.get("sourceUrl"))
    _add_text(graph, assertion, CAT.recordStart, row.get("recordStart"))
    _add_text(graph, assertion, CAT.recordEnd, row.get("recordEnd"))
    _add_integer(graph, assertion, CAT.yearStart, row.get("yearStart"))
    _add_integer(graph, assertion, CAT.yearEnd, row.get("yearEnd"))
    _add_parent_context(graph, database, assertion, concept, row.get("parentContext"))
    dataset_prefix = "AD" if database == "archamap" else "SD"
    for cmid in _as_values(row.get("sourceDatasets")):
        if re.fullmatch(f"{dataset_prefix}[0-9]+", cmid):
            graph.add((assertion, PROV.wasDerivedFrom, canonical_resource_iri(database, cmid)))
    for label in _as_values(row.get("sourceDomain")):
        if label not in INTERNAL_LABELS:
            scheme = domain_scheme_iri(database, label)
            graph.add((assertion, CAT.assertedDomainScheme, scheme))

    for field, predicate in CONTEXT_PROPERTIES.items():
        for context_cmid in _as_values(row.get(field)):
            try:
                context_iri = canonical_resource_iri(database, context_cmid)
            except MalformedPublicResource:
                continue
            graph.add((assertion, predicate, context_iri))

    _add_assertion_geometries(graph, database, row, assertion)


def _add_assertion_geometries(graph, database, row, assertion):
    for index, geojson_value in enumerate(_as_values(row.get("geoCoords"))):
        literal = _canonical_geojson_literal(geojson_value)
        if literal is None:
            continue
        geometry = geometry_iri(database, row, f"geoCoords:{index}:{literal}", assertion_uri=assertion)
        graph.add((assertion, GEO.hasGeometry, geometry))
        graph.add((geometry, RDF.type, GEO.Geometry))
        graph.add((geometry, GEO.asGeoJSON, Literal(literal, datatype=GEO.geoJSONLiteral)))
        graph.add((geometry, CAT.geometryRole, CAT.DatasetAssertionGeometry))

    for geom_id in _as_values(row.get("geoPolygon")):
        geometry = geometry_iri(database, row, f"geoPolygon:{geom_id}", assertion_uri=assertion)
        graph.add((assertion, GEO.hasGeometry, geometry))
        graph.add((geometry, RDF.type, GEO.Geometry))
        graph.add((geometry, CAT.geometryRole, CAT.DatasetAssertionGeometry))
        graph.add((geometry, CAT.geometryIdentifier, Literal(geom_id)))
        literal = _canonical_geojson_literal((row.get("geoPolygonGeoJSON") or {}).get(geom_id))
        if literal is not None:
            graph.add((geometry, GEO.asGeoJSON, Literal(literal, datatype=GEO.geoJSONLiteral)))


def enrich_assertion_geometries(assertion_rows):
    rows = [dict(row) for row in assertion_rows or []]
    geom_ids = sorted({geom_id for row in rows for geom_id in _as_values(row.get("geoPolygon"))})
    if not geom_ids:
        return rows
    try:
        geometry_rows = getQuery(
            """
            UNWIND $geomIDs AS geomID
            MATCH (g:GEOMETRY {geomID: geomID})
            RETURN g.geomID AS geomID, g.geometry AS geometry
            """,
            driver=getDriver("gisdb"),
            params={"geomIDs": geom_ids},
            type="dict",
        )
    except Exception:
        geometry_rows = []
    geometries = {
        str(row.get("geomID")): row.get("geometry")
        for row in geometry_rows or []
        if row.get("geomID") and row.get("geometry")
    }
    for row in rows:
        row["geoPolygonGeoJSON"] = {
            geom_id: geometries[geom_id]
            for geom_id in _as_values(row.get("geoPolygon"))
            if geom_id in geometries
        }
    return rows


def project_assertion(database, row, multiplicity=1):
    """Project exactly one allowlisted USES relationship into a standalone graph."""
    database = normalize_database(database)
    graph = Graph()
    _bind_namespaces(graph)
    identity = (
        str(row.get("datasetCmid") or ""),
        str(row.get("key") or ""),
        str(row.get("conceptCmid") or ""),
    )
    _add_assertion(graph, database, row, {identity: int(multiplicity or 1)})
    return graph


def fetch_assertion_projection(database, assertion_id, geometry_id=None):
    """Resolve a published hash, then project only matching current source data."""
    database = normalize_database(database)
    if not re.fullmatch(r"[0-9a-f]{64}(?:-[0-9a-f]{16})?", assertion_id):
        raise ResourceNotFound("Public assertion not found.")
    if geometry_id is not None and not re.fullmatch(r"[0-9a-f]{24}", geometry_id):
        raise ResourceNotFound("Public geometry not found.")
    identity = lookup_assertion(database, assertion_id.split("-", 1)[0])
    if identity is None:
        raise ResourceNotFound("Public assertion not found.")
    rows = getQuery(ASSERTION_LOOKUP_QUERY, driver=getDriver(database), params=identity, type="dict")
    if len(rows) > 1:
        try:
            validate_collision_groups([{"identities": rows, "multiplicity": len(rows)}])
        except ValueError as exc:
            raise MalformedPublicResource(str(exc)) from exc
    graph = Graph()
    _bind_namespaces(graph)
    wanted = URIRef(f"{RESOURCE_BASE}/{database}/assertion/uses/{assertion_id}")
    geometry = URIRef(f"{RESOURCE_BASE}/{database}/geometry/uses/{assertion_id}/{geometry_id}")
    for row in enrich_assertion_geometries(rows):
        actual = assertion_iri({**row, "database": database}, len(rows))
        if geometry_id is None and actual != wanted:
            continue
        fragment = project_assertion(database, row, len(rows))
        if geometry_id is not None and not list(fragment.triples((geometry, RDF.type, GEO.Geometry))):
            continue
        graph += fragment
    if not len(graph):
        raise ResourceNotFound("Public geometry not found." if geometry_id else "Public assertion not found.")
    return graph


def project_hierarchy_link(database, row):
    """Project one approved broader-to-narrower CONTAINS relationship."""
    database = normalize_database(database)
    graph = Graph()
    _bind_namespaces(graph)
    source = canonical_resource_iri(database, row.get("sourceCmid"))
    target = canonical_resource_iri(database, row.get("targetCmid"))
    _add_contains_event_type_triples(graph, database, source, target, row)
    return graph


def project_resource(database, record, assertions=None, multiplicities=None, hierarchy=None):
    """Build one format-neutral RDF graph from an allowlisted source record."""
    database = normalize_database(database)
    record = dict(record or {})
    labels = set(record.get("labels") or [])
    cmid = record.get("cmid")
    subject = canonical_resource_iri(database, cmid)
    graph = Graph()
    _bind_namespaces(graph)

    if "DELETED" in labels:
        graph.add((subject, RDF.type, CAT.DeprecatedResource))
    else:
        if "CATEGORY" in labels:
            graph.add((subject, RDF.type, CAT.Concept))
            graph.add((subject, RDF.type, SKOS.Concept))
        if "DATASET" in labels:
            graph.add((subject, RDF.type, CAT.Dataset))
            graph.add((subject, RDF.type, DCAT.Dataset))
        if "VARIABLE" in labels:
            graph.add((subject, RDF.type, CAT.Variable))
        if "STACK" in labels:
            graph.add((subject, RDF.type, CAT.Stack))

    if not any(label in labels for label in ("CATEGORY", "DATASET", "DELETED")):
        raise MalformedPublicResource("Resource is not eligible for public RDF publication.")

    graph.add((subject, CAT.cmid, Literal(str(cmid))))
    graph.add((subject, CAT.inDatabase, DATABASES[database]))
    graph.add((subject, CAT.projectionOntologyVersion, Literal(ONTOLOGY_VERSION)))
    _add_text(graph, subject, SKOS.prefLabel, record.get("name"), lang="en")
    for name in _as_values(record.get("names")):
        if name != str(record.get("name") or "").strip():
            graph.add((subject, SKOS.altLabel, Literal(name)))
    _add_text(graph, subject, DCTERMS.description, record.get("description") or record.get("note"))

    if "DATASET" in labels:
        _add_text(graph, subject, DCTERMS.bibliographicCitation, record.get("datasetCitation"))
        _add_dataset_metadata(graph, database, subject, record)
        _add_text(graph, subject, SKOS.altLabel, record.get("shortName"))
        year = _as_values(record.get("yearPublished"))
        if len(year) == 1 and re.fullmatch(r"[0-9]{4}", year[0]):
            graph.add((subject, DCTERMS.issued, Literal(year[0], datatype=XSD.gYear)))

    if "CATEGORY" in labels:
        _add_identifiers(graph, database, subject, record, labels)
        for label in sorted(labels - STRUCTURAL_LABELS - INTERNAL_LABELS):
            scheme = domain_scheme_iri(database, label)
            graph.add((subject, CAT.inDomainScheme, scheme))
            graph.add((scheme, RDF.type, CAT.DomainScheme))
            graph.add((scheme, RDF.type, SKOS.ConceptScheme))
            graph.add((scheme, RDFS.label, Literal(label, lang="en")))

    replacement = record.get("replacementCmid")
    if "DELETED" in labels and replacement:
        replacement_iri = canonical_resource_iri(database, replacement)
        graph.add((subject, CAT.replacedBy, replacement_iri))
        graph.add((subject, DCTERMS.isReplacedBy, replacement_iri))

    multiplicities = multiplicities or {}
    seen_assertions = set()
    for row in assertions or []:
        identity = (str(row.get("datasetCmid") or ""), str(row.get("key") or ""),
                    str(row.get("conceptCmid") or ""))
        iri = assertion_iri({**row, "database": database}, multiplicities.get(identity, 1))
        if iri in seen_assertions:
            raise MalformedPublicResource("Multiple source ties would collapse into one RDF assertion.")
        seen_assertions.add(iri)
    for assertion in assertions or []:
        _add_assertion(graph, database, assertion, multiplicities)

    for link in hierarchy or []:
        source_labels = link.get("sourceLabels") or []
        target_labels = link.get("targetLabels") or []
        other_cmid = link.get("otherCmid")
        if not other_cmid:
            continue
        other = canonical_resource_iri(database, other_cmid)
        if link.get("direction") == "out":
            _add_contains_event_type_triples(graph, database, subject, other, link)
        else:
            _add_contains_event_type_triples(graph, database, other, subject, link)

    return graph


def _collision_map(rows):
    try:
        validate_collision_groups(rows or [])
    except ValueError as exc:
        raise MalformedPublicResource(str(exc)) from exc
    return {
        (str(row.get("datasetCmid") or ""), str(row.get("key") or ""), str(row.get("conceptCmid") or "")):
            int(row.get("multiplicity") or 1)
        for row in rows or []
    }


def fetch_resource_projection(
    database,
    cmid,
    *,
    assertion_offset=0,
    assertion_limit=100,
    include_assertions=True,
):
    database = normalize_database(database)
    limit = max(0, min(int(assertion_limit), MAX_ASSERTIONS_PER_RESPONSE))
    offset = max(0, int(assertion_offset))
    driver = getDriver(database)
    rows = getQuery(NODE_QUERY, driver=driver, params={"cmid": cmid}, type="dict")
    if not rows:
        raise ResourceNotFound("Public CatMapper resource not found.")
    if len(rows) > 1:
        raise MalformedPublicResource("CMID is not unique in the selected database.")

    assertion_rows = getQuery(
        ASSERTION_QUERY,
        driver=driver,
        params={"cmid": cmid, "offset": offset, "limit": limit + 1},
        type="dict",
    ) if limit and include_assertions else []
    has_more = len(assertion_rows) > limit
    assertion_rows = enrich_assertion_geometries(assertion_rows[:limit])
    collisions = getQuery(
        COLLISION_QUERY,
        driver=driver,
        params={"cmid": cmid},
        type="dict",
    ) if assertion_rows else []

    hierarchy_rows = getQuery(
        HIERARCHY_QUERY,
        driver=driver,
        params={"cmid": cmid},
        type="dict",
    )
    hierarchy = (hierarchy_rows[0].get("links") or [])[:MAX_HIERARCHY_LINKS] if hierarchy_rows else []
    hierarchy = [link for link in hierarchy if link and link.get("otherCmid")]

    remember_assertions(database, assertion_rows)
    graph = project_resource(
        database,
        rows[0],
        assertion_rows,
        _collision_map(collisions),
        hierarchy,
    )
    return {
        "graph": graph,
        "record": rows[0],
        "assertionOffset": offset,
        "assertionCount": len(assertion_rows),
        "hasMoreAssertions": has_more,
    }


def iter_public_resource_records(database, *, page_size=1000):
    database = normalize_database(database)
    driver = getDriver(database)
    after = ""
    while True:
        rows = getQuery(
            PUBLIC_RESOURCE_PAGE_QUERY,
            driver=driver,
            params={"after": after, "limit": int(page_size)},
            type="dict",
        )
        if not rows:
            return
        for row in rows:
            yield row
        after = str(rows[-1].get("cmid") or "")


def fetch_domain_scheme_projection(database, slug):
    database = normalize_database(database)
    slug = str(slug or "").strip().lower()
    if not slug or not re.fullmatch(r"[a-z0-9._~-]+", slug):
        raise ResourceNotFound("Public CatMapper domain scheme not found.")
    driver = getDriver(database)
    rows = getQuery(
        DOMAIN_SCHEME_QUERY,
        driver=driver,
        params={"slug": slug},
        type="dict",
    )
    if not rows:
        raise ResourceNotFound("Public CatMapper domain scheme not found.")
    if len(rows) > 1:
        raise MalformedPublicResource("Domain scheme identifier is ambiguous.")

    label = str(rows[0].get("label") or "").strip()
    if label in INTERNAL_LABELS:
        raise ResourceNotFound("Public CatMapper domain scheme not found.")
    subject = domain_scheme_iri(database, label)
    graph = Graph()
    _bind_namespaces(graph)
    graph.add((subject, RDF.type, CAT.DomainScheme))
    graph.add((subject, RDF.type, SKOS.ConceptScheme))
    graph.add((subject, CAT.inDatabase, DATABASES[database]))
    graph.add((subject, CAT.projectionOntologyVersion, Literal(ONTOLOGY_VERSION)))
    display_name = _as_values(rows[0].get("displayName")) or [label]
    graph.add((subject, RDFS.label, Literal(display_name[0], lang="en")))
    graph.add((subject, SKOS.prefLabel, Literal(display_name[0], lang="en")))
    qids = _as_values(rows[0].get("wikidataQID"))
    if len(qids) == 1 and re.fullmatch(r"Q[1-9][0-9]*", qids[0]):
        graph.add((subject, DCTERMS.subject, URIRef(f"https://www.wikidata.org/entity/{qids[0]}")))
    group_label = str(rows[0].get("groupLabel") or "").strip()
    if group_label and group_label != label and group_label not in INTERNAL_LABELS:
        graph.add((subject, DCTERMS.isPartOf, domain_scheme_iri(database, group_label)))
    return graph


def load_jsonld_context():
    candidates = []
    configured = Path(str(__import__("os").environ.get("CATMAPPER_ONTOLOGY_DIR", "")))
    if str(configured):
        candidates.append(configured / "context.jsonld")
    candidates.append(Path(__file__).resolve().parents[2] / "ontology" / "context.jsonld")
    for path in candidates:
        if path.is_file():
            return json.loads(path.read_text(encoding="utf-8"))["@context"]
    raise FileNotFoundError("CatMapper JSON-LD context is not installed.")


def serialize_graph(graph: Graph, media_type: str) -> str:
    if media_type == "text/turtle":
        return graph.serialize(format="turtle")
    if media_type == "application/ld+json":
        compacted = graph.serialize(
            format="json-ld",
            context=load_jsonld_context(),
            auto_compact=True,
            indent=2,
        )
        payload = json.loads(compacted)
        payload["@context"] = CONTEXT_IRI
        return json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
    raise ValueError("Unsupported RDF media type.")
