import { temporal } from '../temporal-proto.js';

export function scheduleIsPaused(scheduleData: Uint8Array): boolean {
  return temporal.api.schedule.v1.Schedule.decode(scheduleData).state?.paused === true;
}
