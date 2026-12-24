//===----------------------------------------------------------------------===//
//                         DuckDB
//
// terminal.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/windows.hpp"
#if !defined(_WIN32) && !defined(WIN32)
#include <termios.h>
#endif

namespace duckdb {

enum KEY_ACTION {
	KEY_NULL = 0,   /* NULL */
	CTRL_A = 1,     /* Ctrl+a */
	CTRL_B = 2,     /* Ctrl-b */
	CTRL_C = 3,     /* Ctrl-c */
	CTRL_D = 4,     /* Ctrl-d */
	CTRL_E = 5,     /* Ctrl-e */
	CTRL_F = 6,     /* Ctrl-f */
	CTRL_G = 7,     /* Ctrl-g */
	CTRL_H = 8,     /* Ctrl-h */
	TAB = 9,        /* Tab */
	CTRL_J = 10,    /* Ctrl+j*/
	CTRL_K = 11,    /* Ctrl+k */
	CTRL_L = 12,    /* Ctrl+l */
	ENTER = 13,     /* Enter */
	CTRL_N = 14,    /* Ctrl-n */
	CTRL_O = 15,    /* Ctrl-O */
	CTRL_P = 16,    /* Ctrl-p */
	CTRL_Q = 17,    /* Ctrl-q */
	CTRL_R = 18,    /* Ctrl-r */
	CTRL_S = 19,    /* Ctrl-s */
	CTRL_T = 20,    /* Ctrl-t */
	CTRL_U = 21,    /* Ctrl+u */
	CTRL_W = 23,    /* Ctrl+w */
	CTRL_X = 24,    /* Ctrl+x */
	CTRL_Y = 25,    /* Ctrl+y */
	CTRL_Z = 26,    /* Ctrl+z */
	ESC = 27,       /* Escape */
	BACKSPACE = 127 /* Backspace */
};

enum class EscapeSequence {
	INVALID = 0,
	UNKNOWN = 1,
	CTRL_MOVE_BACKWARDS,
	CTRL_MOVE_FORWARDS,
	HOME,
	END,
	UP,
	DOWN,
	RIGHT,
	LEFT,
	DELETE_KEY,
	SHIFT_TAB,
	ESCAPE,
	ALT_A,
	ALT_B,
	ALT_C,
	ALT_D,
	ALT_E,
	ALT_F,
	ALT_G,
	ALT_H,
	ALT_I,
	ALT_J,
	ALT_K,
	ALT_L,
	ALT_M,
	ALT_N,
	ALT_O,
	ALT_P,
	ALT_Q,
	ALT_R,
	ALT_S,
	ALT_T,
	ALT_U,
	ALT_V,
	ALT_W,
	ALT_X,
	ALT_Y,
	ALT_Z,
	ALT_BACKSPACE,
	ALT_LEFT_ARROW,
	ALT_RIGHT_ARROW,
	ALT_BACKSLASH,
	CTRL_UP,
	CTRL_DOWN,
	MOUSE_CLICK
};

struct TerminalSize {
	int ws_col = 0;
	int ws_row = 0;
};

struct TerminalColor {
	uint8_t r = 0;
	uint8_t g = 0;
	uint8_t b = 0;
};

struct KeyPress {
	KeyPress() {
	}
	KeyPress(KEY_ACTION action)
	    : // NOLINT: allow implicit conversion from action
	      action(action) {
	}
	KeyPress(EscapeSequence sequence)
	    : // NOLINT: allow implicit conversion from escape sequence
	      action(ESC), sequence(sequence) {
	}

	char action = KEY_NULL;
	EscapeSequence sequence = EscapeSequence::INVALID;
	TerminalSize position;
};

class LinenoiseContext;

class Terminal {
public:
	explicit Terminal(LinenoiseContext &ctx);
	~Terminal();
	Terminal(const Terminal &) = delete;
	Terminal &operator=(const Terminal &) = delete;

public:
	//! Reads and writes the terminal through these file descriptors (standard input and output by default)
	void SetFileDescriptors(int input, int output);
	//! Restores the terminal when the process exits (for a shell that owns the process's terminal)
	void RestoreAtExit();
	int IsUnsupportedTerm();
	int EnableRawMode();
	void DisableRawMode();
	void EnableMouseTracking();
	void DisableMouseTracking();
	bool IsMultiline();
	void SetMultiLine(int ml);

	void ClearScreen();
	void Beep();

	bool IsAtty();
	static int HasMoreData(int fd, idx_t timeout_micros = 0);
	TerminalSize GetTerminalSize();
	bool TryGetBackgroundColor(TerminalColor &color, bool allow_probe);

	char *EditNoTTY();
	int EditRaw(char *buf, size_t buflen, const char *prompt);

	//! Consume all available input and store it for later consumption
	void BufferAvailableInput();

	EscapeSequence ReadEscapeSequence(int ifd, KeyPress &key_press);

#if defined(_WIN32) || defined(WIN32)
	HANDLE GetConsoleInput();
#endif

private:
	TerminalSize TryMeasureTerminalSize();
	TerminalSize GetCursorPosition();
	static idx_t ReadEscapeSequence(int ifd, char sequence[]);
#if !defined(_WIN32) && !defined(WIN32)
	int EnableRawModeInternal(int fd);
	void DisableRawModeInternal(int fd);
#endif

private:
	LinenoiseContext &ctx;
	//! Multi line mode. Default is multi line
	int mlmode = 1;
	//! The terminal's input and output
	int input_fd = 0;
	int output_fd = 1;
#if defined(_WIN32) || defined(WIN32)
	HANDLE console_in = nullptr;
	DWORD old_mode = 0;
#else
	//! In order to restore the terminal
	struct termios orig_termios;
#endif
	int rawmode = 0;
	bool mouse_tracking = false;
	bool restore_at_exit = false;
};

} // namespace duckdb
