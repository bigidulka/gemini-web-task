((input, text, types, target) => {` + promptElements + functionElements + settingsElements + `
  const element = target === 'result' ? document.querySelector('ms-function-call-chunk').querySelector('input') : target === 'prompt' ? document.querySelector('ms-prompt-box').querySelector('textarea') : settings(target);
  input(element, text, types);
  return element.value === text;
})