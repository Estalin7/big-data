"""Último paso de cada flujo (corte SIS o dataset de Explorar): refresca QuickSight.

Los datasets en SPICE son una copia y no ven los datos nuevos de Gold hasta que se recargan. Esta función busca
los datasets SPICE que leen la base Gold de Athena y les pide una recarga; los de consulta directa no la necesitan.
Si QuickSight aún no está configurado, termina sin error (el pipeline no depende del dashboard)."""
import os
import uuid

import boto3

qs = boto3.client("quicksight")
ACCOUNT = os.environ["ACCOUNT_ID"]
GOLD_DB = os.environ["GOLD_DB"]


def _lee_gold(ds):
    for t in ds.get("PhysicalTableMap", {}).values():
        rel, sql = t.get("RelationalTable", {}), t.get("CustomSql", {})
        if rel.get("Schema") == GOLD_DB or GOLD_DB in sql.get("SqlQuery", ""):
            return True
    return False


def handler(event, context):
    recargados, directos = [], []
    try:
        kw = {"AwsAccountId": ACCOUNT}
        while True:
            page = qs.list_data_sets(**kw)
            for s in page.get("DataSetSummaries", []):
                ds = qs.describe_data_set(AwsAccountId=ACCOUNT, DataSetId=s["DataSetId"])["DataSet"]
                if not _lee_gold(ds):
                    continue
                if s.get("ImportMode") == "SPICE":
                    qs.create_ingestion(AwsAccountId=ACCOUNT, DataSetId=s["DataSetId"], IngestionId=str(uuid.uuid4()))
                    recargados.append(s["Name"])
                else:
                    directos.append(s["Name"])
            if not page.get("NextToken"):
                break
            kw["NextToken"] = page["NextToken"]
    except qs.exceptions.ResourceNotFoundException:
        return {"recargados": [], "nota": "QuickSight no está configurado en esta cuenta."}
    except qs.exceptions.LimitExceededException as e:     # una recarga en curso o el límite diario de SPICE
        return {"recargados": recargados, "nota": str(e)[:200]}
    print({"recargados": recargados, "consulta_directa": directos})
    return {"recargados": recargados, "consulta_directa": directos}
