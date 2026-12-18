((input, from, to, blurred, focused, rounds, types) => {
  if (!document.querySelector('ms-prompt-box')) {
    document.body.appendChild(document.createElement('ms-prompt-box')).appendChild(document.createElement('textarea'));
    document.body.appendChild(document.createElement('ms-run-button')).appendChild(document.createElement('button')).appendChild(document.createElement('span'));
  }
  if (!document.querySelector('ms-function-call-chunk')) {
    const form = document.body.appendChild(document.createElement('ms-function-call-chunk')).appendChild(document.createElement('form'));
    form.appendChild(document.createElement('ms-input-field')).appendChild(document.createElement('div')).appendChild(document.createElement('div')).appendChild(document.createElement('input'));
    form.appendChild(document.createElement('button'));
  }
  const settingsSpots = [['selector', 'button', 'span'], ['row', 'li', 'h3'], ['level', 'mat-select', 'span'], ['option', 'mat-option', 'span'], ['system', 'button', 'span'], ['instructions', 'textarea', ''], ['close', 'button', 'span'], ['grounding', 'button', 'span'], ['functions', 'button', 'span'], ['edit', 'button', 'span'], ['declarations', 'textarea', ''], ['save', 'button', 'span'], ['all', 'button', 'span']];
  let settingsRoot = document.querySelector('ms-run-settings');
  if (!settingsRoot) {
    settingsRoot = document.body.appendChild(document.createElement('ms-run-settings'));
    for (const [, tag, inner] of settingsSpots) {
      const node = settingsRoot.appendChild(document.createElement(tag));
      if (inner) node.appendChild(document.createElement(inner));
    }
  }
  const settings = name => settingsRoot.children[settingsSpots.findIndex(([spot]) => spot === name)];
  if (!document.querySelector('ms-playground-toolbar')) {
    document.body.appendChild(document.createElement('ms-playground-toolbar')).appendChild(document.createElement('button')).appendChild(document.createElement('span'));
    const overlay = document.body.appendChild(document.createElement('ms-dialog-overlay'));
    overlay.appendChild(document.createElement('div'));
    overlay.appendChild(document.createElement('mat-dialog-container')).appendChild(document.createElement('button')).appendChild(document.createElement('span'));
    document.body.appendChild(document.createElement('ms-zero-state')).appendChild(document.createElement('button'));
  }
  const toolbar = document.querySelector('ms-playground-toolbar').querySelector('button');
  const backdrop = document.querySelector('ms-dialog-overlay').firstElementChild;
  const dialog = document.querySelector('mat-dialog-container');
  const discard = dialog.querySelector('button');
  const category = document.querySelector('ms-zero-state').querySelector('button');
  const section = innerWidth - 520;
  const box = Math.min(section, 1000);
  const left = 220 + (section - box) / 2;
  let turn = document.querySelector('ms-chat-turn');
  if (!turn) {
    turn = document.body.appendChild(document.createElement('div')).appendChild(document.createElement('ms-chat-turn'));
    turn.appendChild(document.createElement('p'));
    const svg = 'http://www.w3.org/2000/svg';
    turn.appendChild(document.createElement('div')).appendChild(document.createElement('button')).appendChild(document.createElementNS(svg, 'svg')).appendChild(document.createElementNS(svg, 'g')).appendChild(document.createElementNS(svg, 'path'));
  }
  const run = document.querySelector('ms-run-button').querySelector('button');
  const rerun = turn.querySelector('button');
  const textarea = document.querySelector('ms-prompt-box').querySelector('textarea');
  const x = Math.fround(left + box - 126.2);
  const y = innerHeight - 59;
  const button = [x, y, Math.fround(101.2), 32];
  const top = Math.min(197.5 + 212 * (rounds - 1), innerHeight - 307.5);
  const icon = [Math.fround(left + 919 + 25 / 60), Math.fround(top - 10.5 - 5 / 60), Math.fround(15 + 11 / 60), Math.fround(15 + 11 / 60)];
  const rerunPoint = [Math.round(left + 927), Math.round(top - 3)];
  const form = document.querySelector('ms-function-call-chunk').querySelector('form');
  const field = form.querySelector('input');
  const send = form.querySelector('button');
  const fieldRect = [left + 26, top + 231.5, Math.fround(box - 120 - 1 / 3), 32];
  const formRect = [left + 14, top + 193.5, box - 28, 82];
  const spots = {
    prompt: { target: textarea, point: [Math.round(left + box / 2), Math.round(innerHeight - 94.5)], nodes: [textarea, textarea.parentElement], rects: [[left + 25, innerHeight - 105, box - 50, 21], [left + 25, innerHeight - 105, box - 50, 36]] },
    run: { target: run.firstElementChild, point: [Math.round(x + Math.fround(101.2) / 2), y + 16], nodes: [run.firstElementChild, run, run.parentElement], rects: [[Math.fround(x + 45), y + 6, Math.fround(24.2), 20], button, button] },
    turn: { target: turn.firstElementChild, point: [Math.round(left + box / 2), Math.round(top + 62.75)], nodes: [turn], rects: [[left, top, box, 125.5]] },
    rerun: { target: rerun.querySelector('path'), point: rerunPoint, nodes: [rerun.querySelector('path'), rerun.querySelector('g'), rerun.querySelector('svg'), rerun, rerun.parentElement], rects: [icon, icon, [left + 917, top - 13, 20, 20], [left + 911, top - 19, 32, 32], [left + 867, top - 23, 120, 40]] },
    content: { target: turn.parentElement, point: rerunPoint, nodes: [turn.parentElement], rects: [[left, 88, box, top + 81.5]] },
    answer: { target: turn.firstElementChild, point: rerunPoint, nodes: [turn.firstElementChild, turn.parentElement], rects: [[left, 88, box, top + 81.5], [left, 88, box, top + 81.5]] },
    result: { target: field, point: [Math.round(left + 26 + (box - 120 - 1 / 3) / 2), Math.round(top + 247.5)], nodes: [field, field.parentElement, field.parentElement.parentElement, field.parentElement.parentElement.parentElement, form], rects: [fieldRect, fieldRect, fieldRect, [left + 26, top + 205.5, Math.fround(box - 120 - 1 / 3), 58], formRect] },
    submit: { target: send, point: [Math.round(left + box - 86 - 1 / 3 + (60 + 1 / 3) / 2), Math.round(top + 247.5)], nodes: [send, form], rects: [[Math.fround(left + box - 86 - 1 / 3), top + 231.5, Math.fround(60 + 1 / 3), 32], formRect] },
  };
  const column = innerWidth - 300;
  for (const [name, rect] of [['selector', [column + 16, 92, 268, 36]], ['row', [innerWidth - 553, 256, 540, 50]], ['level', [column + 16, 300, 268, 40]], ['option', [column + 16, 330, 268, 48]], ['system', [column + 16, 184, 268, 48]], ['instructions', [innerWidth - 525, 356, 500, 300]], ['close', [innerWidth - 47, 13, 40, 40]], ['grounding', [innerWidth - 50, 549, 36, 20]], ['functions', [innerWidth - 50, 502, 36, 20]], ['edit', [innerWidth - 93, 497, 28, 28]], ['declarations', [innerWidth / 2 - 300, 110, 600, 320]], ['save', [innerWidth / 2 + 303, 618, 104, 36]], ['all', [innerWidth - 550, 117, 80, 36]]]) {
    const node = settings(name);
    const target = node.firstElementChild ?? node;
    spots[name] = { target, point: [Math.round(rect[0] + rect[2] / 2), Math.round(rect[1] + rect[3] / 2)], nodes: target === node ? [node, settingsRoot] : [target, node, settingsRoot], rects: target === node ? [rect, [column, 0, 300, innerHeight]] : [rect, rect, [column, 0, 300, innerHeight]] };
  }
  const chatPoint = [innerWidth - 372, 32];
  const discardPoint = [Math.round(innerWidth / 2 + 137), Math.round(innerHeight / 2 + 33.5)];
  spots.newchat = { target: toolbar.firstElementChild, point: chatPoint, nodes: [toolbar.firstElementChild, toolbar], rects: [[innerWidth - 384, 20, 24, 24], [innerWidth - 392, 12, 40, 40]] };
  spots.backdrop = { target: backdrop, point: chatPoint, nodes: [backdrop], rects: [[0, 0, innerWidth, innerHeight]] };
  spots.discard = { target: discard.firstElementChild, point: discardPoint, nodes: [discard.firstElementChild, discard, dialog], rects: [[discardPoint[0] - 63, discardPoint[1] - 10, 126, 20], [discardPoint[0] - 75, discardPoint[1] - 18, 150, 36], [innerWidth / 2 - 280, innerHeight / 2 - 110, 560, 220]] };
  spots.category = { target: category, point: discardPoint, nodes: [category], rects: [[discardPoint[0] - 120, discardPoint[1] - 40, 240, 80]] };
  const focusable = { prompt: textarea, run, rerun, result: field, submit: send, newchat: toolbar, dialog, selector: settings('selector'), row: settings('row'), level: settings('level'), option: settings('option'), system: settings('system'), instructions: settings('instructions'), close: settings('close'), grounding: settings('grounding'), functions: settings('functions'), edit: settings('edit'), declarations: settings('declarations'), save: settings('save'), all: settings('all') };
  const spot = spots[to];
  const movement = from ? [spot.point[0] - spots[from].point[0], spot.point[1] - spots[from].point[1]] : [0, 0];
  input(spot.nodes, spot.rects, spot.target, from ? spots[from].target : null, spot.point, movement, focusable[blurred] ?? null, focusable[focused] ?? null, types);
})