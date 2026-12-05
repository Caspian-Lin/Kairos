import { defaultKeymap, history, historyKeymap } from "@codemirror/commands";
import { yaml } from "@codemirror/lang-yaml";
import {
  HighlightStyle, foldAll, foldGutter, foldKeymap, foldService, foldedRanges, forceParsing,
  indentUnit, syntaxHighlighting, syntaxTree, unfoldAll,
} from "@codemirror/language";
import { gotoLine, openSearchPanel, search, searchKeymap } from "@codemirror/search";
import { Annotation, Compartment, EditorState, RangeSetBuilder, Transaction, countColumn } from "@codemirror/state";
import { Decoration, EditorView, ViewPlugin, ViewUpdate, keymap, lineNumbers, showPanel } from "@codemirror/view";
import { tags } from "@lezer/highlight";
import { forwardRef, useImperativeHandle, useLayoutEffect, useMemo, useRef } from "react";

const fromSource = Annotation.define<boolean>();
const editorPhrases = EditorState.phrases.of({
  Find: "搜索 YAML",
  Replace: "替换为",
  next: "下一处",
  previous: "上一处",
  all: "全选匹配",
  "match case": "区分大小写",
  regexp: "正则",
  "by word": "整词",
  replace: "替换",
  "replace all": "全部替换",
  close: "关闭搜索",
  "Go to line": "跳到行",
  go: "跳转",
  "current match": "当前匹配",
  "on line": "行",
  "Fold line": "折叠这一项",
  "Unfold line": "展开这一项",
  "folded code": "已折叠的内容",
  unfold: "展开",
});
const yamlHighlightStyle = HighlightStyle.define([
  { tag: tags.definition(tags.propertyName), class: "yaml-key" },
  { tag: [tags.content, tags.string], color: "var(--accent-ink)" },
  { tag: [tags.keyword, tags.labelName, tags.typeName, tags.special(tags.string)], color: "var(--warn-ink)" },
  { tag: tags.comment, class: "yaml-comment" },
  { tag: tags.invalid, color: "var(--err-ink)" },
]);

function indentGuides(view: EditorView) {
  const { state } = view;
  const ranges = new RangeSetBuilder<Decoration>();
  let lastLine = 0;
  for (const { from, to } of view.visibleRanges) {
    const firstLine = Math.max(lastLine + 1, state.doc.lineAt(from).number);
    lastLine = state.doc.lineAt(to).number;
    for (let number = firstLine; number <= lastLine; number++) {
      const line = state.doc.line(number);
      const whitespace = line.text.match(/^[ \t]*/)?.[0] ?? "";
      const columns = countColumn(whitespace, state.tabSize);
      if (columns) {
        ranges.add(line.from, line.from, Decoration.line({
          attributes: { class: "yaml-indent", style: `--yaml-indent-width: ${columns}ch` },
        }));
      }
    }
  }
  return ranges.finish();
}

const yamlIndentGuides = ViewPlugin.fromClass(class {
  decorations;
  constructor(view: EditorView) {
    this.decorations = indentGuides(view);
  }
  update(update: ViewUpdate) {
    if (update.docChanged || update.viewportChanged) this.decorations = indentGuides(update.view);
  }
}, { decorations: (plugin) => plugin.decorations });

const commentedSetting = /^#\s*(?:[\w.-]+|"[^"]+"|'[^']+'):(?:\s|$)/;

const yamlSectionFolding = foldService.of((state, from, to) => {
  const line = state.doc.lineAt(from);
  const indent = line.text.search(/\S/);
  if (indent < 0) return null;

  const start = line.from + indent;
  const first = syntaxTree(state).resolveInner(start, 1);
  const commentedKey = first.name === "Comment" && commentedSetting.test(line.text.slice(indent));
  let pairEnd = 0;
  let blockScalar = false;
  if (!commentedKey) {
    for (let node: typeof first | null = first; node?.from === start; node = node.parent) {
      if (node.name === "Pair") {
        pairEnd = node.to;
        blockScalar = node.getChild("BlockLiteral") !== null;
        break;
      }
    }
    if (!pairEnd) return null;
  }

  // An adjacent comment belongs to the preceding setting. A blank line or a sibling setting ends it.
  let end = to;
  let adjacent = true;
  for (let number = line.number + 1; number <= state.doc.lines; number++) {
    const next = state.doc.line(number);
    const nextIndent = next.text.search(/\S/);
    if (nextIndent < 0) {
      adjacent = false;
      continue;
    }
    if (nextIndent === indent && next.text[indent] === "#" &&
        !commentedSetting.test(next.text.slice(indent))) {
      if (adjacent) end = next.to;
      continue;
    }
    if (nextIndent <= indent) break;
    end = next.to;
    // For a block scalar the annotation follows its body at key indentation.
    adjacent = blockScalar;
  }
  return end > to && end >= pairEnd ? { from: to, to: end } : null;
});

function yamlPath(state: EditorState, position: number) {
  const line = state.doc.lineAt(position);
  const firstText = line.text.search(/\S/);
  const from = firstText < 0 ? position : Math.max(position, line.from + firstText);
  const path: string[] = [];
  const current = syntaxTree(state).resolveInner(from, from === line.to ? -1 : 1);
  for (let node: typeof current | null = current; node; node = node.parent) {
    if (node.name !== "Pair") continue;
    const key = node.getChild("Key");
    if (key) path.push(state.sliceDoc(key.from, key.to));
  }
  return path.reverse().join(" › ") || "根级";
}

function yamlPathPanel(view: EditorView) {
  const dom = document.createElement("div");
  dom.className = "yaml-path-panel";
  const label = document.createElement("span");
  label.textContent = "当前位置";
  const path = document.createElement("code");
  dom.append(label, path);
  const refresh = () => view.requestMeasure({
    key: path,
    read() {
      let cursor = view.state.selection.main.from;
      foldedRanges(view.state).between(cursor, cursor, (from, to) => {
        if (from < cursor && cursor <= to) cursor = view.state.doc.lineAt(from).from;
      });
      const { top, bottom } = view.lineBlockAt(cursor);
      const visibleTop = view.scrollDOM.scrollTop - view.documentPadding.top;
      const visibleBottom = visibleTop + view.scrollDOM.clientHeight;
      const position = bottom > visibleTop && top < visibleBottom
        ? cursor
        : view.lineBlockAtHeight(Math.max(0, visibleTop)).from;
      return yamlPath(view.state, position);
    },
    write(value) {
      if (path.textContent !== value) {
        path.textContent = value;
        path.title = value;
      }
    },
  });
  return {
    dom,
    top: true,
    mount() {
      refresh();
      view.scrollDOM.addEventListener("scroll", refresh, { passive: true });
    },
    update(update: ViewUpdate) {
      if (update.selectionSet || update.docChanged || update.geometryChanged ||
          foldedRanges(update.startState) !== foldedRanges(update.state) ||
          syntaxTree(update.startState) !== syntaxTree(update.state)) refresh();
    },
    destroy() {
      view.scrollDOM.removeEventListener("scroll", refresh);
    },
  };
}

export interface YamlEditorHandle {
  jumpTo: (line: number, column: number) => void;
  openSearch: () => void;
  openGoToLine: () => void;
  foldTopLevel: () => void;
  unfoldAll: () => void;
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
        foldGutter(),
        history(),
        keymap.of([...searchKeymap, ...foldKeymap, ...defaultKeymap, ...historyKeymap]),
        search({ top: true, literal: true }),
        editorPhrases,
        yaml(),
        yamlSectionFolding,
        showPanel.of(yamlPathPanel),
        yamlIndentGuides,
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
    openSearch() {
      if (view.current) openSearchPanel(view.current);
    },
    openGoToLine() {
      if (view.current) gotoLine(view.current);
    },
    foldTopLevel() {
      const editor = view.current;
      if (!editor) return;
      forceParsing(editor, editor.state.doc.length, 50);
      foldAll(editor);
    },
    unfoldAll() {
      if (view.current) unfoldAll(view.current);
    },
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
