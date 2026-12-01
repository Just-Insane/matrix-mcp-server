import { Filter } from "matrix-js-sdk";

/** Restricts room sections of sync; global account and to-device events remain. */
export function coordinationSyncFilter(userId: string, roomId: string | undefined): Filter {
  if (!roomId || !roomId.startsWith("!") || /\s/.test(roomId)) throw new Error("COORDINATION_ROOM_REQUIRED");
  const filter = new Filter(userId);
  filter.setDefinition({ room: { rooms: [roomId] } });
  return filter;
}
