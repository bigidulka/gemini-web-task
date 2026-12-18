((input, text, types, target) => {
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
  const element = target === 'result' ? document.querySelector('ms-function-call-chunk').querySelector('input') : target === 'prompt' ? document.querySelector('ms-prompt-box').querySelector('textarea') : settings(target);
  input(element, text, types);
  return element.value === text;
})