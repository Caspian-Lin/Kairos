import { defaultKeymap, history, historyKeymap } from "@codemirror/commands";
import { yaml } from "@codemirror/lang-yaml";
import { HighlightStyle, indentUnit, syntaxHighlighting } from "@codemirror/language";
import { Annotation, Compartment, EditorState, Transaction } from "@codemirror/state";
import { EditorView, keymap, lineNumbers } from "@codemirror/view";
import { tags } from "@lezer/highlight";
import { forwardRef, useImperativeHandle, useLayoutEffect, useMemo, useRef } from "react";

const fromSource = Annotation.define<boolean>();
const yamlHighlightStyle = HighlightStyle.define([
  { tag: tags.definition(tags.propertyName), class: "yaml-key" },
  { tag: [tags.content, tags.string], color: "var(--accent-ink)" },
  { tag: [tags.keyword, tags.labelName, tags.typeName, tags.special(tags.string)], color: "var(--warn-ink)" },
  { tag: tags.comment, class: "yaml-comment" },
  { tag: tags.invalid, color: "var(--err-ink)" },
]);

export interface YamlEditorHandle {
  jumpTo: (line: number, column: number) => void;
}

interface YamlEditorProps {
  source: string;
  onChange: (source: string) => void;
  readOnly: boolean;
  invalid: boolean;
  describedBy: string;
}

export const YamlEditor = forwardRef<YamlEditorHandle, YamlEditorProps>(function YamlEditor(
  { source, onChange, readOnly, invalid, describedBy },
  ref
) {
  const container = useRef<HTMLDivElement>(null);
  const view = useRef<EditorView | null>(null);
  const change = useRef(onChange);
  const attributes = useMemo(() => new Compartment(), []);

  useLayoutEffect(() => {
    change.current = onChange;
  }, [onChange]);

  useLayoutEffect(() => {
    if (!container.current) return;
    const editor = new EditorView({
      parent: container.current,
      extensions: [
        lineNumbers(),
        history(),
        keymap.of([...defaultKeymap, ...historyKeymap]),
        yaml(),
        indentUnit.of("  "),
        EditorState.tabSize.of(2),
        syntaxHighlighting(yamlHighlightStyle),
        attributes.of([]),
        EditorView.updateListener.of((update) => {
          if (update.transactions.some((transaction) => transaction.docChanged && !transaction.annotation(fromSource))) {
            change.current(update.state.doc.toString());
          }
        }),
      ],
    });

    view.current = editor;
    return () => {
      view.current = null;
      editor.destroy();
    };
  }, [attributes]);

  useLayoutEffect(() => {
    const editor = view.current;
    if (!editor) return;
    const doc = editor.state.toText(source);
    if (!editor.state.doc.eq(doc)) {
      editor.dispatch({
        changes: { from: 0, to: editor.state.doc.length, insert: doc },
        annotations: [fromSource.of(true), Transaction.addToHistory.of(false)],
      });
    }
  }, [source]);

  useLayoutEffect(() => {
    view.current?.dispatch({
      effects: attributes.reconfigure([
        EditorState.readOnly.of(readOnly),
        EditorView.editable.of(!readOnly),
        EditorView.contentAttributes.of({
          id: "config-yaml",
          "aria-labelledby": "config-yaml-label",
          "aria-describedby": describedBy,
          "aria-invalid": String(invalid),
          "aria-readonly": String(readOnly),
          spellcheck: "false",
          autocapitalize: "off",
          autocomplete: "off",
        }),
      ]),
    });
  }, [attributes, describedBy, invalid, readOnly]);

  useImperativeHandle(ref, () => ({
    jumpTo(line, column) {
      const editor = view.current;
      if (!editor) return;
      const doc = editor.state.doc;
      const target = doc.line(Math.min(line, doc.lines));
      const offset = target.from + Array.from(target.text).slice(0, column - 1).join("").length;
      editor.dispatch({
        selection: { anchor: offset },
        effects: EditorView.scrollIntoView(offset, { y: "center" }),
      });
      editor.focus();
    },
  }), []);

  return <div ref={container} className="config-yaml mono" data-invalid={invalid} />;
});
