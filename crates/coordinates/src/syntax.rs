//! Tree-sitter uses LF rows and UTF-8 byte columns regardless of LSP encoding.
use tree_sitter::{InputEdit, Node, Point, Tree};

use crate::{ByteRange, Edit};

/// Half-open byte span within the exact revision parsed by this node.
pub fn range(node: Node<'_>) -> ByteRange {
    node.byte_range()
}

/// Parser input is a byte stream. A parser may resume within a code point.
pub fn input(text: &str, offset: usize) -> &[u8] {
    text.as_bytes().get(offset..).unwrap_or_default()
}

pub(super) fn input_edit(buffer: &text::BufferSnapshot, edit: &Edit<'_>) -> InputEdit {
    let position = |offset| {
        let point = buffer.offset_to_point(offset);
        Point::new(point.row as usize, point.column as usize)
    };
    let start_position = position(edit.range.start);
    let extent = point(edit.replacement);
    let new_end_position = Point::new(
        start_position.row + extent.row,
        if extent.row == 0 {
            start_position.column + extent.column
        } else {
            extent.column
        },
    );
    InputEdit {
        start_byte: edit.range.start,
        old_end_byte: edit.range.end,
        new_end_byte: edit.range.start + edit.replacement.len(),
        start_position,
        old_end_position: position(edit.range.end),
        new_end_position,
    }
}

/// Edit a copy so a failed reparse leaves the cached source tree usable.
pub fn edited(tree: &Tree, before: &str, after: &str) -> Tree {
    let mut copy = tree.clone();
    copy.edit(&replacement(before, after));
    copy
}

// A single replacement between exact common boundaries covers disjoint edits,
// merged CRDT changes, undo and reads moving backwards through history.
fn replacement(before: &str, after: &str) -> InputEdit {
    let start = before
        .chars()
        .zip(after.chars())
        .take_while(|(a, b)| a == b)
        .map(|(ch, _)| ch.len_utf8())
        .sum::<usize>();
    let suffix = before[start..]
        .chars()
        .rev()
        .zip(after[start..].chars().rev())
        .take_while(|(a, b)| a == b)
        .map(|(ch, _)| ch.len_utf8())
        .sum::<usize>();
    let old_end = before.len() - suffix;
    let new_end = after.len() - suffix;
    InputEdit {
        start_byte: start,
        old_end_byte: old_end,
        new_end_byte: new_end,
        start_position: point(&before[..start]),
        old_end_position: point(&before[..old_end]),
        new_end_position: point(&after[..new_end]),
    }
}

fn point(prefix: &str) -> Point {
    // Tree-sitter counts LF rows and byte columns, including multibyte text.
    Point::new(
        prefix.bytes().filter(|b| *b == b'\n').count(),
        prefix
            .rsplit_once('\n')
            .map_or(prefix.len(), |(_, tail)| tail.len()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splice_uses_byte_columns_and_complete_code_points() {
        let edit = replacement("한\n🙂éx", "한\n🙂ê\n한x");
        assert_eq!(edit.start_position, Point::new(1, 4));
        assert_eq!(edit.old_end_position, Point::new(1, 6));
        assert_eq!(edit.new_end_position, Point::new(2, 3));
        assert_eq!(
            (edit.start_byte, edit.old_end_byte, edit.new_end_byte),
            (8, 10, 14)
        );
    }

    #[test]
    fn batch_positions_use_preimage_bytes_and_descending_order() -> anyhow::Result<()> {
        use text::{Buffer, BufferId, ReplicaId};

        use crate::{Edit, EditBatch};
        let before =
            Buffer::new(ReplicaId::LOCAL, BufferId::new(1)?, "한🙂a\néx\ny").into_snapshot();
        let mut edits = [
            Edit {
                range: 3..7,
                replacement: "ê",
            },
            Edit {
                range: 7..11,
                replacement: "\n한\n🙂",
            },
            Edit {
                range: 14..14,
                replacement: "\r한",
            },
        ];
        let batch = EditBatch::new(&before, &mut edits, 1024)?;
        assert!(std::ptr::eq(batch.preimage(), &before));
        let edits = batch.syntax_edits().collect::<Vec<_>>();
        let [last, middle, first] = edits.as_slice() else {
            anyhow::bail!("expected one input edit per replacement");
        };
        assert_eq!(
            (last.start_byte, last.old_end_byte, last.new_end_byte),
            (14, 14, 18)
        );
        assert_eq!(last.start_position, Point::new(2, 1));
        assert_eq!(last.new_end_position, Point::new(2, 5));
        assert_eq!(
            (middle.start_byte, middle.old_end_byte, middle.new_end_byte),
            (7, 11, 16)
        );
        assert_eq!(middle.start_position, Point::new(0, 7));
        assert_eq!(middle.old_end_position, Point::new(1, 2));
        assert_eq!(middle.new_end_position, Point::new(2, 4));
        assert_eq!(
            (first.start_byte, first.old_end_byte, first.new_end_byte),
            (3, 7, 5)
        );
        assert_eq!(first.new_end_position, Point::new(0, 5));
        Ok(())
    }
}
