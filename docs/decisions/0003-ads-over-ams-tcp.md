# 0003. ADS over AMS/TCP is the next fieldbus family

Status: accepted
Source: #151

## Context

VISION.md lists further fieldbus gateways after Modbus. AMS/TCP is a documented
little-endian request/response bus on TCP 48898. Hashi already has the
connector contract (`check` / `discover` / `read`), Modbus as the
polling-fieldbus pattern, and a rule that vendor clients stay out of the
default build.

Plants that already wrap this bus in OPC UA are reachable through
`source.opcua`. Devices that speak only AMS/TCP are not.

## Decision

1. Add optional feature `ads` in the single hashi package (ADR 0001).
2. The first slice is read-only polling over AMS/TCP. Map entries name a
   symbol with index group, index offset, length, and value type.
   `discover` reports the map. `read` polls, spools until the sink acks, and
   turns transport errors into bad quality for that device without stopping
   other devices.
3. Encode and decode the published AMS/TCP and ADS Read layouts in-tree.
   Refuse unknown command ids, non-zero reserved header bytes, and truncated
   frames.
4. The first command on a connection is Read Device Info. No AMS response
   within timeout fails `check` closed. Do not implement an unpublished
   router handshake to make a runtime answer.
5. Encrypted or session-wrapped ADS is UNKNOWN and refused. No silent
   downgrade and no extra framing.
6. No vendor crate. No UDP discovery. No writes. Writes, if they come,
   follow ADR 0002 as a later host-authorized `[[writer]]`.

Name-to-handle symbol upload and device notifications are later slices. The
first map carries group, offset, and length the same way Modbus maps carry
addresses.

## Consequences

`hashi run` gains `source.ads`. The conformance kit gains an in-process
AMS/TCP simulator, then a container fixture. Existing configuration without
`source.ads` is unchanged. OPC UA remains the path for devices that already
wrap this bus.

## Rejected

- Depending on an external ADS library in the default build.
- Treating OPC UA as sufficient for devices that do not expose it.
