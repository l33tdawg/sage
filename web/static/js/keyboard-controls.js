// WebKit on macOS can skip native controls during sequential keyboard
// navigation. Make the normal document order explicit. Respect widgets that
// manage their own tab stops, including roving tabs and focus-only targets.
function sageElement(tag, props, ...children) {
    const control = tag === 'button' || tag === 'select' || tag === 'summary' ||
        (tag === 'a' && props?.href != null) ||
        (tag === 'input' && props?.type !== 'hidden');
    if (control && !props?.disabled && props?.tabIndex == null && props?.tabindex == null) {
        props = { ...props, tabindex: 0 };
    }
    return preact.h(tag, props, ...children);
}
