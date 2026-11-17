import zigpy.zcl.foundation as f

READ_REQ = f.GENERAL_COMMANDS[f.GeneralCommand.Read_Attributes].schema
READ_RSP = f.GENERAL_COMMANDS[f.GeneralCommand.Read_Attributes_rsp].schema
DEFAULT_RSP = f.GENERAL_COMMANDS[f.GeneralCommand.Default_Response].schema
REPORT = f.GENERAL_COMMANDS[f.GeneralCommand.Report_Attributes].schema


# coordinateur

def build_read_request(tsn, attr_ids):
    hdr = f.ZCLHeader.general(tsn, f.GeneralCommand.Read_Attributes)
    return hdr.serialize() + READ_REQ(attribute_ids=attr_ids).serialize()


def parse_response(data):
    hdr, payload = f.ZCLHeader.deserialize(data)
    if hdr.command_id == f.GeneralCommand.Read_Attributes_rsp:
        rsp, _ = READ_RSP.deserialize(payload)
        records = [{
            "attr_id": int(r.attrid),
            "status": r.status.name,
            "value": None if r.value is None else r.value.value,
        } for r in rsp.status_records]
        return {"tsn": hdr.tsn, "type": "read_rsp", "records": records}
    if hdr.command_id == f.GeneralCommand.Report_Attributes:
        rep, _ = REPORT.deserialize(payload)
        records = [{"attr_id": int(a.attrid), "value": a.value.value}
                   for a in rep.attribute_reports]
        return {"tsn": hdr.tsn, "type": "report", "records": records}
    if hdr.command_id == f.GeneralCommand.Default_Response:
        rsp, _ = DEFAULT_RSP.deserialize(payload)
        return {"tsn": hdr.tsn, "type": "default_rsp", "status": rsp.status.name}
    raise ValueError(f"commande inattendue 0x{hdr.command_id:02X}")


# noeud

def parse_request(data):
    hdr, payload = f.ZCLHeader.deserialize(data)
    if not hdr.frame_control.is_general or hdr.command_id != f.GeneralCommand.Read_Attributes:
        raise ValueError("seul Read Attributes est gere")
    req, _ = READ_REQ.deserialize(payload)
    return hdr, [int(a) for a in req.attribute_ids]


def build_read_response(tsn, records):
    hdr = f.ZCLHeader.general(tsn, f.GeneralCommand.Read_Attributes_rsp,
                              direction=f.Direction.Server_to_Client)
    return hdr.serialize() + READ_RSP(status_records=records).serialize()


def build_default_response(tsn, command_id, status):
    hdr = f.ZCLHeader.general(tsn, f.GeneralCommand.Default_Response,
                              direction=f.Direction.Server_to_Client)
    return hdr.serialize() + DEFAULT_RSP(command_id=command_id, status=status).serialize()


def build_report(tsn, attributes):
    # attributes : liste de (attr_id, zcl_type, valeur typee)
    hdr = f.ZCLHeader.general(tsn, f.GeneralCommand.Report_Attributes,
                              direction=f.Direction.Server_to_Client)
    reports = [f.Attribute(attrid=aid, value=f.TypeValue(type=zt, value=v))
               for aid, zt, v in attributes]
    return hdr.serialize() + REPORT(attribute_reports=reports).serialize()