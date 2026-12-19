-- NULL follows the global WebRTC switch. Only false overrides it.
ALTER TABLE tracker_rules ADD COLUMN webrtc INTEGER;
