from rdflib import Graph, URIRef, Literal
from ckanext.dcat.profiles.chem_dcat_ap import ChemDCATAPProfile
from ckanext.dcat.profiles.base import DCT, PROV


def test_multiple_and_incomplete_variables():
    profile = ChemDCATAPProfile(Graph())
    measurement = URIRef("https://example.org/measurement")
    profile._graph_measurement_variables({"variableMeasured": [
        {"variableMeasured_name": "solvent", "variableMeasured_value": "MeOD",
         "variableMeasured_tsurl": "https://example.org/solvent"},
        {"variableMeasured_name": "scans", "variableMeasured_value": 0},
        {"variableMeasured_name": "temperature"}, {}, None,
    ]}, measurement)
    graph = Graph().parse(data=profile.g.serialize(format="turtle"), format="turtle")
    nodes = list(graph.objects(measurement, DCT.relation))
    assert len(nodes) == 3
    solvent = next(n for n in nodes if (n, DCT.title, Literal("solvent")) in graph)
    assert (solvent, PROV.value, Literal("MeOD")) in graph
    assert (solvent, DCT.type, URIRef("https://example.org/solvent")) in graph
    assert any((n, PROV.value, Literal("0")) in graph for n in nodes)


def test_missing_variables():
    profile = ChemDCATAPProfile(Graph())
    profile._graph_measurement_variables({}, URIRef("https://example.org/m"))
    assert len(profile.g) == 0
