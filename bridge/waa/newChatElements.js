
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