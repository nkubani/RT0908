"""Couche MAC LoRaWAN 1.0.3 cote objet : trames, chiffrement AES et MIC (AES-CMAC).

Les champs multi-octets sont en little-endian sur l'air ; les EUI et DevAddr
sont manipules ici en big-endian (comme dans ChirpStack) et retournes a l'envoi.
"""
from dataclasses import dataclass

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.primitives.cmac import CMAC

UP, DOWN = 0, 1


def aes(key, data):
    """AES-128 en mode ECB (bloc par bloc)."""
    enc = Cipher(algorithms.AES(key), modes.ECB()).encryptor()
    return enc.update(data) + enc.finalize()


def mic(key, data):
    c = CMAC(algorithms.AES(key))
    c.update(data)
    return c.finalize()[:4]


@dataclass
class Session:
    dev_addr: bytes          # 4 octets, big-endian
    nwk_skey: bytes          # Network Session Key : MIC
    app_skey: bytes          # Application Session Key : chiffrement des donnees
    fcnt_up: int = 0
    fcnt_down: int = 0


# ------------------------------------------------------------------ activation OTAA

def join_request(app_key, join_eui, dev_eui, dev_nonce):
    """MHDR | JoinEUI | DevEUI | DevNonce | MIC(AppKey)"""
    msg = b"\x00" + join_eui[::-1] + dev_eui[::-1] + dev_nonce.to_bytes(2, "little")
    return msg + mic(app_key, msg)


def join_accept(app_key, phy, dev_nonce):
    """Dechiffre et verifie un Join Accept ; renvoie la Session ou None."""
    if len(phy) not in (17, 33) or phy[0] != 0x20:
        return None
    # le serveur "chiffre" avec AES-decrypt : l'objet retrouve le clair avec AES-encrypt
    plain = aes(app_key, phy[1:])
    body, code = plain[:-4], plain[-4:]
    if mic(app_key, phy[:1] + body) != code:
        return None
    app_nonce, net_id, dev_addr = body[0:3], body[3:6], body[6:10]
    base = app_nonce + net_id + dev_nonce.to_bytes(2, "little")
    return Session(dev_addr=dev_addr[::-1],
                   nwk_skey=aes(app_key, b"\x01" + base + bytes(7)),
                   app_skey=aes(app_key, b"\x02" + base + bytes(7)))


# ------------------------------------------------------------------ trames de donnees

def _block(first, direction, dev_addr, fcnt, last):
    return bytes([first]) + bytes(4) + bytes([direction]) + dev_addr[::-1] \
        + fcnt.to_bytes(4, "little") + b"\x00" + bytes([last])


def crypt(key, direction, dev_addr, fcnt, payload):
    """Chiffrement du FRMPayload (flux AES, identique dans les deux sens)."""
    out = bytearray()
    for i in range(0, len(payload), 16):
        s = aes(key, _block(0x01, direction, dev_addr, fcnt, i // 16 + 1))
        out += bytes(a ^ b for a, b in zip(payload[i:i + 16], s))
    return bytes(out)


def frame_mic(s, direction, fcnt, msg):
    return mic(s.nwk_skey, _block(0x49, direction, s.dev_addr, fcnt, len(msg)) + msg)


def data_up(s, fport, payload, confirmed=False, ack=False):
    """MHDR | DevAddr | FCtrl | FCnt | FPort | FRMPayload chiffre | MIC"""
    mhdr = 0x80 if confirmed else 0x40
    fctrl = 0x20 if ack else 0x00           # ADR desactive, bit ACK si besoin
    key = s.app_skey if fport else s.nwk_skey
    msg = bytes([mhdr]) + s.dev_addr[::-1] + bytes([fctrl]) + (s.fcnt_up & 0xFFFF).to_bytes(2, "little") \
        + bytes([fport]) + crypt(key, UP, s.dev_addr, s.fcnt_up, payload)
    return msg + frame_mic(s, UP, s.fcnt_up, msg)


def dev_addr_of(phy):
    return phy[1:5][::-1] if len(phy) >= 12 else None


def data_down(s, phy):
    """Verifie le MIC et dechiffre un downlink ; renvoie un dict ou None."""
    mtype = phy[0] >> 5
    if mtype not in (3, 5) or len(phy) < 12:          # unconfirmed / confirmed data down
        return None
    fctrl = phy[5]
    fcnt = int.from_bytes(phy[6:8], "little") | (s.fcnt_down & ~0xFFFF)
    msg, code = phy[:-4], phy[-4:]
    if frame_mic(s, DOWN, fcnt, msg) != code:
        return None
    s.fcnt_down = fcnt + 1
    i = 8 + (fctrl & 0x0F)                             # FOpts (commandes MAC) ignorees
    fport, payload = None, b""
    if len(msg) > i:
        fport = msg[i]
        payload = crypt(s.app_skey if fport else s.nwk_skey, DOWN, s.dev_addr, fcnt, msg[i + 1:])
    return {"confirmed": mtype == 5, "fport": fport, "payload": payload, "fcnt": fcnt}
