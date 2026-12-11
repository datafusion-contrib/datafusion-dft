// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::io::{stdout, Stdout, Write};

use color_eyre::Result;
use crossterm::{
    cursor,
    event::{DisableBracketedPaste, EnableBracketedPaste},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, Clear, ClearType},
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Layout},
    style::Style,
    text::Span,
    widgets::{Paragraph, Widget},
    Frame, Terminal, TerminalOptions, Viewport,
};
use ratatui_textarea::TextArea;

pub(super) struct InlineTerminal {
    terminal: Terminal<CrosstermBackend<Stdout>>,
}

/// Minimum viewport rows: one status row and one editor row.
const MIN_VIEWPORT_HEIGHT: u16 = 2;

fn viewport_height(configured: u16) -> u16 {
    configured.max(MIN_VIEWPORT_HEIGHT)
}

impl InlineTerminal {
    pub fn new(height: u16) -> Result<Self> {
        // Construct the terminal before enabling raw mode. Drop restores the mode
        // on all subsequent error paths. The alternate screen is never entered.
        let terminal = Terminal::with_options(
            CrosstermBackend::new(stdout()),
            TerminalOptions {
                viewport: Viewport::Inline(viewport_height(height)),
            },
        )?;
        let mut inline = Self { terminal };
        enable_raw_mode()?;
        execute!(inline.terminal.backend_mut(), EnableBracketedPaste)?;
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let _ = disable_raw_mode();
            let _ = execute!(stdout(), DisableBracketedPaste, cursor::Show);
            previous(info);
        }));
        Ok(inline)
    }

    pub fn draw(
        &mut self,
        editor: &TextArea<'_>,
        prompt: &str,
        status: Option<&str>,
    ) -> Result<()> {
        self.terminal.draw(|frame| {
            render_frame(frame, editor, prompt, status);
        })?;
        Ok(())
    }

    pub fn write(&mut self, text: &str) -> Result<()> {
        self.terminal.autoresize()?;
        // Insert one line at a time so output larger than the screen reaches
        // scrollback without allocating a terminal-sized result buffer.
        let width = self.terminal.size()?.width.max(1) as usize;
        for line in text.lines() {
            for part in wrap_line(line, width) {
                self.terminal.insert_before(1, |buffer| {
                    Paragraph::new(part).render(buffer.area, buffer);
                })?;
            }
        }
        Ok(())
    }
}

fn cleanup_inline_viewport<W: Write>(writer: &mut W, row: u16) -> std::io::Result<()> {
    // Move to the start of the inline viewport and clear downward directly.
    // Do not call `Terminal::clear()`, because it queries cursor position via
    // `ESC [ 6 n` and races with `EventStream::drop`, leaving an unread
    // `ESC [ row ; col R` reply in stdin for the shell.
    execute!(
        writer,
        cursor::MoveTo(0, row),
        Clear(ClearType::FromCursorDown),
        DisableBracketedPaste,
        cursor::Show
    )
}

impl Drop for InlineTerminal {
    fn drop(&mut self) {
        let row = self.terminal.get_frame().area().y;
        let _ = cleanup_inline_viewport(self.terminal.backend_mut(), row);
        let _ = disable_raw_mode();
    }
}

// Render the prompt on the same row as the editor. Use a top status row when
// a status message is active or the terminal is too narrow for inline input.
fn render_frame(frame: &mut Frame<'_>, editor: &TextArea<'_>, prompt: &str, status: Option<&str>) {
    let area = frame.area();
    if let Some(status) = status {
        let [status_area, input_area] =
            Layout::vertical([Constraint::Length(1), Constraint::Min(1)]).areas(area);
        frame.render_widget(Paragraph::new(status), status_area);
        frame.render_widget(editor, input_area);
        return;
    }

    let prompt_width = Span::raw(prompt).width();
    if usize::from(area.width) > prompt_width {
        let [prompt_area, input_area] =
            Layout::horizontal([Constraint::Length(prompt_width as u16), Constraint::Min(1)])
                .areas(area);
        frame.render_widget(Paragraph::new(prompt), prompt_area);
        frame.render_widget(editor, input_area);
    } else {
        let [prompt_area, input_area] =
            Layout::vertical([Constraint::Length(1), Constraint::Min(1)]).areas(area);
        frame.render_widget(Paragraph::new(prompt), prompt_area);
        frame.render_widget(editor, input_area);
    }
}

// Wrap at grapheme boundaries so wide results remain present in scrollback.
fn wrap_line(line: &str, width: usize) -> Vec<String> {
    let span = Span::raw(line);
    let mut lines = Vec::new();
    let mut part = String::new();
    let mut used = 0;
    for grapheme in span.styled_graphemes(Style::default()) {
        let columns = Span::raw(grapheme.symbol).width();
        if used + columns > width && !part.is_empty() {
            lines.push(std::mem::take(&mut part));
            used = 0;
        }
        part.push_str(grapheme.symbol);
        used += columns;
    }
    lines.push(part);
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::{backend::TestBackend, buffer::Buffer, style::Modifier};
    use ratatui_textarea::CursorMove;

    fn draw_buffer(
        width: u16,
        height: u16,
        editor: &TextArea<'_>,
        prompt: &str,
        status: Option<&str>,
    ) -> Buffer {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal
            .draw(|frame| render_frame(frame, editor, prompt, status))
            .unwrap();
        terminal.backend().buffer().clone()
    }

    fn row_text(buffer: &Buffer, row: u16) -> String {
        (0..buffer.area.width)
            .map(|col| buffer[(col, row)].symbol())
            .collect()
    }

    #[test]
    fn renders_cursor_on_same_line_as_prompt() {
        let editor = TextArea::default();
        let buffer = draw_buffer(40, 5, &editor, "flightsql> ", None);

        assert!(row_text(&buffer, 0).starts_with("flightsql> "));
        assert!(buffer[(11, 0)].modifier.contains(Modifier::REVERSED));
        assert!(!buffer[(0, 1)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn aligns_multiline_input_beside_prompt() {
        let mut editor = TextArea::new(vec!["SELECT 1".into(), "FROM t".into()]);
        editor.move_cursor(CursorMove::Bottom);
        editor.move_cursor(CursorMove::End);

        let buffer = draw_buffer(40, 5, &editor, "dft> ", None);

        assert!(row_text(&buffer, 0).starts_with("dft> SELECT 1"));
        assert!(row_text(&buffer, 1).starts_with("     FROM t"));
        assert!(buffer[(11, 1)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn renders_status_above_editor() {
        let editor = TextArea::default();
        let buffer = draw_buffer(40, 5, &editor, "dft> ", Some("Executing. Ctrl+C: cancel"));

        assert!(row_text(&buffer, 0).starts_with("Executing. Ctrl+C: cancel"));
        assert!(buffer[(0, 1)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn falls_back_to_vertical_layout_when_terminal_is_narrow() {
        let editor = TextArea::default();
        let buffer = draw_buffer(8, 5, &editor, "flightsql> ", None);

        assert!(row_text(&buffer, 0).starts_with("flightsq"));
        assert!(buffer[(0, 1)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn renders_cursor_at_origin_with_empty_prompt() {
        let editor = TextArea::default();
        let buffer = draw_buffer(20, 5, &editor, "", None);

        assert!(buffer[(0, 0)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn wraps_wide_results_without_losing_unicode() {
        let text = "ab界e\u{301}xy";
        let lines = wrap_line(text, 4);
        assert_eq!(lines.concat(), text);
        assert_eq!(lines, ["ab界", "e\u{301}xy"]);
        assert_eq!(wrap_line("", 80), [""]);
    }

    #[test]
    fn viewport_height_keeps_status_and_editor_rows() {
        assert_eq!(viewport_height(0), 2);
        assert_eq!(viewport_height(1), 2);
        assert_eq!(viewport_height(2), 2);
        assert_eq!(viewport_height(25), 25);
        assert_eq!(viewport_height(u16::MAX), u16::MAX);
    }

    #[test]
    fn cleanup_clears_viewport_without_cursor_query() {
        for (row, expected_move) in [(0u16, "\x1b[1;1H"), (67u16, "\x1b[68;1H")] {
            let mut out = Vec::new();
            cleanup_inline_viewport(&mut out, row).unwrap();
            let seq = String::from_utf8(out).unwrap();

            assert!(seq.contains(expected_move), "seq: {seq:?}");
            assert!(seq.contains("\x1b[J"), "seq: {seq:?}");
            assert!(seq.contains("\x1b[?2004l"), "seq: {seq:?}");
            assert!(seq.contains("\x1b[?25h"), "seq: {seq:?}");
            assert!(!seq.contains("\x1b[6n"), "unexpected DSR query in {seq:?}");
        }
    }
}
