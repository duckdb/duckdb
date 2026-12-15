/* linenoise.h -- VERSION 1.0
 *
 * Guerrilla line editing library against the idea that a line editing lib
 * needs to be 20,000 lines of C code.
 *
 * See linenoise.c for more information.
 *
 * ------------------------------------------------------------------------
 *
 * Copyright (c) 2010-2014, Salvatore Sanfilippo <antirez at gmail dot com>
 * Copyright (c) 2010-2013, Pieter Noordhuis <pcnoordhuis at gmail dot com>
 *
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are
 * met:
 *
 *  *  Redistributions of source code must retain the above copyright
 *     notice, this list of conditions and the following disclaimer.
 *
 *  *  Redistributions in binary form must reproduce the above copyright
 *     notice, this list of conditions and the following disclaimer in the
 *     documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
 * "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
 * LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
 * A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
 * HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
 * SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
 * LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 * DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
 * THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

#ifndef __LINENOISE_H
#define __LINENOISE_H

typedef struct _linenoiseCompletions {
	void *internal_ptr;
} * linenoiseCompletions;

#ifdef __cplusplus
extern "C" {
#endif

enum linenoiseTerminalColorMode {
	LINENOISE_UNKNOWN_MODE = 0,
	LINENOISE_DARK_MODE = 1,
	LINENOISE_LIGHT_MODE = 2,
	LINENOISE_MIXED_MODE = 3
};

typedef void(linenoiseCompletionCallback)(const char *, linenoiseCompletions *, void *user_data);
typedef char *(linenoiseFormatCallback)(const char *, void *user_data);

/* The line editor's state: terminal, history, callbacks and rendering settings. There is one per terminal, and
 * nothing of the line editor lives outside of it. */
typedef struct _linenoiseContext {
	void *internal_ptr;
} * linenoiseContext;

linenoiseContext linenoiseCreateContext(void *user_data);
void linenoiseFreeContext(linenoiseContext ctx);

/* Read and write the terminal through these file descriptors (standard input and output by default). */
void linenoiseSetFileDescriptors(linenoiseContext ctx, int input_fd, int output_fd);
/* Put the terminal back as it was when the process exits (for the shell that owns the process's terminal). */
void linenoiseRestoreTerminalAtExit(linenoiseContext ctx);
void linenoiseDisableRawMode(linenoiseContext ctx);
void linenoiseSetHighlighting(linenoiseContext ctx, int enabled);
int linenoiseIsHighlighting(linenoiseContext ctx);

void linenoiseSetCompletionCallback(linenoiseContext ctx, linenoiseCompletionCallback *);
void linenoiseSetFormatCallback(linenoiseContext ctx, linenoiseFormatCallback *);
void linenoiseAddCompletion(linenoiseCompletions *, const char *line, const char *completion, size_t nCompletion,
                            size_t completion_start, const char *completion_type, size_t score, char extra_char);

char *linenoise(linenoiseContext ctx, const char *prompt);
void linenoiseFree(void *ptr);
int linenoiseHistoryAdd(linenoiseContext ctx, const char *line);
size_t linenoiseHistoryLength(linenoiseContext ctx);
const char *linenoiseHistoryEntry(linenoiseContext ctx, size_t index);
int linenoiseHistorySetMaxLen(linenoiseContext ctx, int len);
int linenoiseHistorySave(linenoiseContext ctx, const char *filename);
int linenoiseHistoryLoad(linenoiseContext ctx, const char *filename);
void linenoiseClearScreen(linenoiseContext ctx);
/* The size of the terminal in columns and rows (0 when it is not known). */
void linenoiseGetTerminalSize(linenoiseContext ctx, int *columns, int *rows);
int linenoiseIsTerminal(linenoiseContext ctx);
void linenoiseSetMultiLine(linenoiseContext ctx, int ml);
void linenoiseSetErrorRendering(linenoiseContext ctx, int enabled);
void linenoiseSetCompletionRendering(linenoiseContext ctx, int enabled);
size_t linenoiseComputeRenderWidth(const char *buf, size_t len);
int linenoiseGetRenderPosition(const char *buf, size_t len, int max_width, int *n);
void linenoiseSetPrompt(linenoiseContext ctx, const char *continuation, const char *continuationSelected,
                        const char *scrollUp, const char *scrollDown);
int linenoiseGetTerminalColorMode(linenoiseContext ctx, int allow_probe);

#ifdef __cplusplus
}
#endif

#endif /* __LINENOISE_H */
