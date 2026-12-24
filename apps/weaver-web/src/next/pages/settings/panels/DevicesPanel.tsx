// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useSettingsPanelActive } from "../framework";
import { TvDevicesScreen } from "./TvDevices";

/**
 * Devices and apps, a screen of the TV app. While the search looks through
 * every panel it draws nothing and holds no pairing open.
 */
export function DevicesPanel() {
  return useSettingsPanelActive() ? <TvDevicesScreen /> : null;
}
