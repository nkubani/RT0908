// Codec ChirpStack (charge utile de 7 octets, big-endian)
//   octets 0-1 : temperature, int16, 0,01 C
//   octets 2-3 : humidite, uint16, 0,01 %
//   octets 4-5 : pression, uint16, 0,1 hPa
//   octet  6   : batterie, uint8, %
// port 1 : mesure periodique, port 2 : reponse a une demande de lecture
function decodeUplink(input) {
  var b = input.bytes;
  if (b.length < 7) {
    return { errors: ["charge utile trop courte"] };
  }
  var t = (b[0] << 8) | b[1];
  return {
    data: {
      temperature: (t > 32767 ? t - 65536 : t) / 100,
      humidity: ((b[2] << 8) | b[3]) / 100,
      pressure: ((b[4] << 8) | b[5]) / 10,
      battery: b[6],
      reply: input.fPort === 2
    }
  };
}

// demande de lecture : 1 octet sur le port 10
function encodeDownlink(input) {
  return { bytes: [1], fPort: 10 };
}
