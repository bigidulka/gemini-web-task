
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