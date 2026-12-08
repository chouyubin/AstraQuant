import copy
import hashlib
import json
from datetime import datetime

import pytest

from aq_next.data.ifind_history import IfindHistoryAdapter,IfindHistoryError,_HttpReply
from aq_next.data.ifind_minute_observations import build_manifest,read_observation,_digest,_public_rows
from aq_next.data.minute_replay_imports import validate_minute_replay_dataset,MinuteReplayImportError


START,END="2026-10-31T09:30:00+08:00","2026-10-31T10:30:00+08:00"
AT=datetime.fromisoformat("2026-10-31T11:00:00+08:00")


class Transport:
    def __init__(self,echo_timeformat=""):
        self.calls=[];self.echo_timeformat=echo_timeformat
    def post(self,url,**kwargs):
        query=copy.deepcopy(kwargs["json_body"])
        self.calls.append(query)
        assert query["functionpara"]["Timeformat"]==""
        query["functionpara"]["Timeformat"]=self.echo_timeformat
        table={"open":["10.000"],"high":["11"],"low":["9"],"close":["10.5"],"volume":["123.000"],"amount":[None]}
        body={"errorcode":0,"inputParams":query,"tables":[{"thscode":query["codes"],"time":["2026-10-31 10:30:00"],"table":table}]}
        return _HttpReply(200,None,json.dumps(body).encode())
    def get(self,url,**kwargs):
        raw=json.dumps({"thscodes":["920001.BJ"],"datas":[{"thscode":"920001.BJ","name":"受控证券"}]}).encode()
        return _HttpReply(200,None,raw)


def fetched(kind,echo=""):
    transport=Transport(echo)
    adapter=IfindHistoryAdapter({"provider_id":"IFIND","auth_mode":"access_token"},
        {"access_token":"controlled-format-token"},transport=transport,clock=lambda:AT)
    if kind=="v1": result=adapter.fetch_minutes("600000.SH",START,END)
    elif kind=="v2": result=adapter.fetch_minute_observation("600000.SH",START,END)
    elif kind=="v3": result=adapter.fetch_minute_observation_by_security("受控证券","920001.BJ",START,END)
    else: result=adapter.fetch_minute_raw_liquidity("600000.SH",START,END)
    return result,transport


def built(kind):
    result,_=fetched(kind)
    source={**result["source"],"source_revision":"dsr_"+"a"*32,"source_revision_status":"TRACKED"}
    rows=_public_rows(result["rows"]) if kind=="v1" else result["rows"]
    raw=result["_source_response_bytes"]
    security=result.get("_security_response_bytes")
    return build_manifest(source,raw,rows,security_raw=security),raw,security,source,rows


def resign(manifest,raw):
    manifest["response_sha256"]=hashlib.sha256(raw).hexdigest()
    digest=_digest(manifest)
    manifest.update(content_digest=digest,dataset_id="mrd_"+digest[:32])
    return manifest


def closure(manifest,raw,security):
    blobs={"source-response.json":raw,"security-response.json":security}
    return validate_minute_replay_dataset(manifest["dataset_id"],json.dumps(manifest).encode(),blobs.__getitem__)


@pytest.mark.parametrize("kind",["v1","v2","v3","raw_liquidity"])
def test_every_new_minute_wire_uses_documented_empty_beijing_value(kind):
    result,transport=fetched(kind)
    assert len(transport.calls)==1 and result["rows"]
    assert result["source"]["status"] in {"AVAILABLE","PARTIAL"}
    assert result["source"]["volume_unit"]==result["source"]["amount_unit"]=="UNVERIFIED"
    assert result.get("execution_authority",result["source"].get("execution_authority",False)) is False


@pytest.mark.parametrize("kind",["v1","v2","v3","raw_liquidity"])
def test_new_network_response_cannot_echo_legacy_spelling(kind):
    result,_=fetched(kind,"BeiJingTime")
    assert result["rows"]==[]
    assert (result.get("error_code") or result["source"]["status"])=="IFIND_RESPONSE_REQUEST_MISMATCH"


@pytest.mark.parametrize("kind",["v1","v2","v3"])
def test_new_manifest_contract_is_digest_bound_and_old_cold_bytes_remain_exact(kind):
    manifest,raw,security,source,rows=built(kind)
    assert manifest["request_timeformat"]==""
    assert closure(manifest,raw,security)["facts"]["paper_data_eligible"] is False
    before=json.dumps(manifest,sort_keys=True)
    old=copy.deepcopy(manifest);old.pop("request_timeformat")
    body=json.loads(raw);body["inputParams"]["functionpara"]["Timeformat"]="BeiJingTime"
    old_raw=json.dumps(body).encode()
    resign(old,old_raw)
    old_before=json.dumps(old,sort_keys=True)
    assert read_observation(old,old_raw,security_raw=security)["rows"]
    assert closure(old,old_raw,security)["facts"]["paper_data_eligible"] is False
    assert json.dumps(old,sort_keys=True)==old_before and json.dumps(manifest,sort_keys=True)==before
    # New builders cannot opt back into the historical contract via metadata.
    attempted={**source,"request_timeformat":"BeiJingTime",
        "response_evidence":{"kind":"HTTP_RESPONSE_BYTES","sha256":hashlib.sha256(old_raw).hexdigest()}}
    with pytest.raises((ValueError,IfindHistoryError)):
        build_manifest(attempted,old_raw,rows,security_raw=security)
    # Rehashing the outer bytes does not make cross-contract echoes valid.
    for altered,body_raw in ((copy.deepcopy(old),raw),(copy.deepcopy(manifest),old_raw)):
        resign(altered,body_raw)
        with pytest.raises(MinuteReplayImportError):closure(altered,body_raw,security)
    for invalid in (None,"BeiJingTime","LocalTime",False):
        altered=copy.deepcopy(manifest);altered["request_timeformat"]=invalid;resign(altered,raw)
        with pytest.raises(MinuteReplayImportError):closure(altered,raw,security)
    altered=copy.deepcopy(manifest);altered.pop("request_timeformat")
    with pytest.raises(MinuteReplayImportError):closure(altered,raw,security)
