/*
This file is part of Telegram Desktop,
the official desktop application for the Telegram messaging service.

For license and copyright information please follow this link:
https://github.com/telegramdesktop/tdesktop/blob/master/LEGAL
*/
#pragma once

#include "base/basic_types.h"

class QKeyEvent;

namespace Ui {

class ScrollArea;

[[nodiscard]] bool HandleVimNavigation(
	not_null<QKeyEvent*> event,
	not_null<ScrollArea*> scroll,
	Fn<void(int)> scrollTo,
	Fn<void(int)> navigate = nullptr);

} // namespace Ui
