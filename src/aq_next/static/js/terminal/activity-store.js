import { fetchRuntimeActivity } from '../api.js';

let activity = null;
let activityError = null;
let activityRefreshedAt = null;
let inflight = null;
const listeners = new Set();

export const getActivity = () => ({ activity, activityError, activityRefreshedAt });
export function subscribeActivity(fn) { listeners.add(fn); return () => listeners.delete(fn); }
export function refreshActivity() {
  if (inflight) return inflight;
  inflight = (async () => {
    try {
      activity = await fetchRuntimeActivity();
      activityError = null;
      activityRefreshedAt = Date.now();
    } catch (error) {
      activity = null;
      activityError = error;
    } finally {
      inflight = null;
      for (const listener of listeners) listener();
    }
  })();
  return inflight;
}
