/*
This file is part of Telegram Desktop,
the official desktop application for the Telegram messaging service.

For license and copyright information please follow this link:
https://github.com/telegramdesktop/tdesktop/blob/master/LEGAL
*/
#include "ui/controls/vim_navigation.h"

#include "ui/widgets/scroll_area.h"

#include <algorithm>

#include <QtGui/QKeyEvent>
#include <QtWidgets/QScrollBar>

namespace Ui {
namespace {

constexpr auto kScrollSteps = 9;

} // namespace

bool HandleVimNavigation(
		not_null<QKeyEvent*> event,
		not_null<ScrollArea*> scroll,
		Fn<void(int)> scrollTo,
		Fn<void(int)> navigate) {
	const auto modifiers = Qt::ShiftModifier
		| Qt::ControlModifier
		| Qt::AltModifier
		| Qt::MetaModifier;
	if (event->modifiers() & modifiers) {
		return false;
	}
	auto delta = int64(0);
	switch (event->key()) {
	case Qt::Key_J:
		delta = int64(kScrollSteps) * scroll->verticalScrollBar()->singleStep();
		break;
	case Qt::Key_K:
		delta = -int64(kScrollSteps) * scroll->verticalScrollBar()->singleStep();
		break;
	case Qt::Key_D:
		delta = scroll->verticalScrollBar()->pageStep();
		break;
	case Qt::Key_U:
		delta = -int64(scroll->verticalScrollBar()->pageStep());
		break;
	case Qt::Key_H:
	case Qt::Key_L:
		event->accept();
		if (navigate && !event->isAutoRepeat()) {
			navigate((event->key() == Qt::Key_H) ? -1 : 1);
		}
		return true;
	default:
		return false;
	}
	const auto target = int(std::clamp(
		int64(scroll->scrollTop()) + delta,
		int64(0),
		int64(scroll->scrollTopMax())));
	event->accept();
	scrollTo(target);
	return true;
}

} // namespace Ui
