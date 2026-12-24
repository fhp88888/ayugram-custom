/*
This file is part of Telegram Desktop,
the official desktop application for the Telegram messaging service.

For license and copyright information please follow this link:
https://github.com/telegramdesktop/tdesktop/blob/master/LEGAL
*/
#pragma once

#include "storage/download_priority.h"

#include <optional>

namespace Media {

inline constexpr auto kPreloadScreensAbove = 0;
inline constexpr auto kPreloadScreensBelow = 10;
inline constexpr auto kHeavyScreensAbove = 1;
inline constexpr auto kHeavyScreensBelow = 2;

enum class PreloadMode {
	Full,
	DownloadOnly,
};

struct PreloadRange {
	int from = 0;
	int till = 0;
	int heavyFrom = 0;
	int heavyTill = 0;
	int visibleTop = 0;
	int visibleBottom = 0;

	[[nodiscard]] std::optional<PreloadMode> modeFor(int top, int bottom) const {
		if (top >= till || bottom <= from) {
			return std::nullopt;
		}
		return (top < heavyTill)
			? PreloadMode::Full
			: PreloadMode::DownloadOnly;
	}

	[[nodiscard]] int priorityFor(int top, int bottom) const {
		namespace Priority = Storage::DownloadPriority;
		return (bottom <= visibleTop || top >= till)
			? Priority::kPreloadFar
			: (top < visibleBottom)
			? Priority::kVisible
			: (top < heavyTill)
			? Priority::kPreloadNear
			: Priority::kPreloadFar;
	}
};

[[nodiscard]] inline PreloadRange ComputePreloadRange(int top, int bottom) {
	const auto height = bottom - top;
	return {
		top - kPreloadScreensAbove * height,
		bottom + kPreloadScreensBelow * height,
		top - kHeavyScreensAbove * height,
		bottom + kHeavyScreensBelow * height,
		top,
		bottom,
	};
}

} // namespace Media
