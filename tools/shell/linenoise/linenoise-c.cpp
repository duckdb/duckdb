#include "linenoise.hpp"
#include "linenoise_context.hpp"
#include "linenoise.h"
#include "history.hpp"
#include "terminal.hpp"
#include "highlighting.hpp"
#include "duckdb/common/string_util.hpp"
#include "shell_highlight.hpp"

#if defined(_WIN32) || defined(WIN32)
#define strdup _strdup
#endif

using duckdb::Highlighting;
using duckdb::History;
using duckdb::idx_t;
using duckdb::Linenoise;
using duckdb::LinenoiseContext;
using duckdb::Terminal;

/* The high level function that is the main API of the linenoise library.
 * This function checks if the terminal has basic capabilities, just checking
 * for a blacklist of stupid terminals, and later either calls the line
 * editing function or uses dummy fgets() so that you will be able to type
 * something even in the most desperate of the conditions. */
static LinenoiseContext &Convert(linenoiseContext ctx) {
	return *reinterpret_cast<LinenoiseContext *>(ctx);
}

linenoiseContext linenoiseCreateContext(void *user_data) {
	auto ctx = new LinenoiseContext();
	ctx->user_data = user_data;
	return reinterpret_cast<linenoiseContext>(ctx);
}

void linenoiseFreeContext(linenoiseContext ctx) {
	delete reinterpret_cast<LinenoiseContext *>(ctx);
}

void linenoiseSetFileDescriptors(linenoiseContext ctx, int input_fd, int output_fd) {
	Convert(ctx).terminal.SetFileDescriptors(input_fd, output_fd);
}

void linenoiseRestoreTerminalAtExit(linenoiseContext ctx) {
	Convert(ctx).terminal.RestoreAtExit();
}

void linenoiseDisableRawMode(linenoiseContext ctx) {
	Convert(ctx).terminal.DisableRawMode();
}

void linenoiseSetHighlighting(linenoiseContext ctx, int enabled) {
	Convert(ctx).highlighting_enabled = enabled != 0;
}

int linenoiseIsHighlighting(linenoiseContext ctx) {
	return Convert(ctx).highlighting_enabled;
}

char *linenoise(linenoiseContext context, const char *prompt) {
	auto &ctx = Convert(context);
	char buf[LINENOISE_MAX_LINE];
	int count;

	if (!ctx.terminal.IsAtty()) {
		/* Not a tty: read from file / pipe. In this mode we don't want any
		 * limit to the line size, so we call a function to handle that. */
		return ctx.terminal.EditNoTTY();
	} else if (ctx.terminal.IsUnsupportedTerm()) {
		size_t len;

		printf("%s", prompt);
		fflush(stdout);
		if (fgets(buf, LINENOISE_MAX_LINE, stdin) == NULL) {
			return NULL;
		}
		len = strlen(buf);
		while (len && (buf[len - 1] == '\n' || buf[len - 1] == '\r')) {
			len--;
			buf[len] = '\0';
		}
		return strdup(buf);
	} else {
		count = ctx.terminal.EditRaw(buf, LINENOISE_MAX_LINE, prompt);
		if (count == -1) {
			return NULL;
		}
		return strdup(buf);
	}
}

/* This is just a wrapper the user may want to call in order to make sure
 * the linenoise returned buffer is freed with the same allocator it was
 * created with. Useful when the main program is using an alternative
 * allocator. */
void linenoiseFree(void *ptr) {
	free(ptr);
}

/* ================================ History ================================= */

/* This is the API call to add a new entry in the linenoise history.
 * It uses a fixed array of char pointers that are shifted (memmoved)
 * when the history max length is reached in order to remove the older
 * entry and make room for the new one, so it is not exactly suitable for huge
 * histories, but will work well for a few hundred of entries.
 *
 * Using a circular buffer is smarter, but a bit more complex to handle. */
int linenoiseHistoryAdd(linenoiseContext ctx, const char *line) {
	return Convert(ctx).history.Add(line);
}

/* Set the maximum length for the history. This function can be called even
 * if there is already some history, the function will make sure to retain
 * just the latest 'len' elements if the new history length value is smaller
 * than the amount of items already inside the history. */
size_t linenoiseHistoryLength(linenoiseContext ctx) {
	return Convert(ctx).history.GetLength();
}

const char *linenoiseHistoryEntry(linenoiseContext ctx, size_t index) {
	return Convert(ctx).history.GetEntry(index);
}

int linenoiseHistorySetMaxLen(linenoiseContext ctx, int len) {
	if (len < 0) {
		return 0;
	}
	return Convert(ctx).history.SetMaxLength(idx_t(len));
}

/* Save the history in the specified file. On success 0 is returned
 * otherwise -1 is returned. */
int linenoiseHistorySave(linenoiseContext ctx, const char *filename) {
	return Convert(ctx).history.Save(filename);
}

/* Load the history from the specified file. If the file does not exist
 * zero is returned and no operation is performed.
 *
 * If the file exists and the operation succeeded 0 is returned, otherwise
 * on error -1 is returned. */
int linenoiseHistoryLoad(linenoiseContext ctx, const char *filename) {
	return Convert(ctx).history.Load(filename);
}

/* Register a callback function to be called for tab-completion. */
void linenoiseSetCompletionCallback(linenoiseContext ctx, linenoiseCompletionCallback *fn) {
	Convert(ctx).completionCallback = fn;
}

/* Register a callback function to be called to format the input before returning it to the shell. */
void linenoiseSetFormatCallback(linenoiseContext ctx, linenoiseFormatCallback *fn) {
	Convert(ctx).formatCallback = fn;
}

void linenoiseSetMultiLine(linenoiseContext ctx, int ml) {
	Convert(ctx).terminal.SetMultiLine(ml);
}

void linenoiseSetErrorRendering(linenoiseContext ctx, int enabled) {
	Convert(ctx).enableErrorRendering = enabled != 0;
}

void linenoiseSetCompletionRendering(linenoiseContext ctx, int enabled) {
	Convert(ctx).enableCompletionRendering = enabled != 0;
}

void linenoiseSetPrompt(linenoiseContext context, const char *continuation, const char *continuationSelected,
                        const char *scrollUp, const char *scrollDown) {
	auto &ctx = Convert(context);
	ctx.continuationPrompt = continuation;
	ctx.continuationSelectedPrompt = continuationSelected;
	ctx.scrollUpPrompt = scrollUp;
	ctx.scrollDownPrompt = scrollDown;
}

/* This function is used by the callback function registered by the user
 * in order to add completion options given the input string when the
 * user typed <tab>. See the example.c source code for a very easy to
 * understand example. */
void linenoiseAddCompletion(linenoiseCompletions *lc, const char *zLine, const char *completion, size_t nCompletion,
                            size_t completion_start, const char *completion_type, size_t score, char extra_char) {
	auto &completions = *reinterpret_cast<duckdb::TabCompletion *>(lc);
	duckdb::Completion c;
	c.original_completion = duckdb::string(completion, nCompletion);
	c.completion.reserve(completion_start + nCompletion + 1);
	c.completion += duckdb::string(zLine, completion_start);
	c.completion += c.original_completion;
	c.completion_type = Linenoise::GetCompletionType(completion_type);
	c.cursor_pos = c.completion.size();
	c.score = score;
	c.extra_char = extra_char;
	completions.completions.push_back(std::move(c));
}

size_t linenoiseComputeRenderWidth(const char *buf, size_t len) {
	return Linenoise::ComputeRenderWidth(buf, len);
}

int linenoiseGetRenderPosition(const char *buf, size_t len, int max_width, int *n) {
	return Linenoise::GetRenderPosition(buf, len, max_width, n);
}

void linenoiseClearScreen(linenoiseContext ctx) {
	Convert(ctx).terminal.ClearScreen();
}

void linenoiseGetTerminalSize(linenoiseContext ctx, int *columns, int *rows) {
	auto size = Convert(ctx).terminal.GetTerminalSize();
	*columns = size.ws_col;
	*rows = size.ws_row;
}

int linenoiseIsTerminal(linenoiseContext ctx) {
	return Convert(ctx).terminal.IsAtty();
}

int linenoiseGetTerminalColorMode(linenoiseContext ctx, int allow_probe) {
	duckdb::TerminalColor background_color;
	if (!Convert(ctx).terminal.TryGetBackgroundColor(background_color, allow_probe != 0)) {
		return LINENOISE_UNKNOWN_MODE;
	}
	// calculate the brightness
	double brightness = 0.2126 * background_color.r + 0.7152 * background_color.g + 0.0722 * background_color.b;
	// determine light or dark mode based on the brightness
	// if the value is too much in the middle we leave it as mixed
	if (brightness <= 96) {
		return LINENOISE_DARK_MODE;
	}
	if (brightness >= 160) {
		return LINENOISE_LIGHT_MODE;
	}
	return LINENOISE_MIXED_MODE;
}
