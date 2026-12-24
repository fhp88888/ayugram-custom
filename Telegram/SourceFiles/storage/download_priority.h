/*
This file is part of Telegram Desktop,
the official desktop application for the Telegram messaging service.

For license and copyright information please follow this link:
https://github.com/telegramdesktop/tdesktop/blob/master/LEGAL
*/
#pragma once

namespace Storage::DownloadPriority {

inline constexpr auto kViewer = 3;
inline constexpr auto kVisible = 2;
inline constexpr auto kStreaming = 1;
inline constexpr auto kDefault = 0;
inline constexpr auto kDefaultAged = -1;
inline constexpr auto kPreloadNear = -2;
inline constexpr auto kPreloadFar = -3;

} // namespace Storage::DownloadPriority
