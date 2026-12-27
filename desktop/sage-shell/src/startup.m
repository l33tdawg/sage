// The first WKWebView process can take longer to start than the window itself.
// Offer local guidance on that same window until WebKit has a document to show.
#import <AppKit/AppKit.h>

@interface SAGEStartHeading : NSTextField
@property(nonatomic, weak) NSButton *helpButton;
@end

@implementation SAGEStartHeading
- (BOOL)acceptsFirstResponder { return YES; }

// A read-only NSTextField normally never reports keyboard focus.
- (BOOL)isAccessibilityFocused {
    return self.window.isKeyWindow && self.window.firstResponder == self;
}

- (void)setAccessibilityFocused:(BOOL)focused {
    if (focused) [self.window makeFirstResponder:self];
}

- (void)keyDown:(NSEvent *)event {
    if ([event.charactersIgnoringModifiers isEqualToString:@"\t"]) {
        // AppKit can rebuild the key loop as the window first becomes key.
        [self.window makeFirstResponder:self.helpButton];
    } else {
        [super keyDown:event];
    }
}
@end

@interface SAGEStartupView : NSView
@property(nonatomic, readonly) SAGEStartHeading *heading;
@property(nonatomic, readonly) NSTextField *intro;
@end

@implementation SAGEStartupView
- (instancetype)initWithFrame:(NSRect)frame {
    self = [super initWithFrame:frame];
    if (!self) return nil;
    self.autoresizingMask = NSViewWidthSizable | NSViewHeightSizable;

    _heading = [SAGEStartHeading labelWithString:@"Connecting to SAGE"];
    _heading.font = [NSFont systemFontOfSize:30 weight:NSFontWeightBold];
    if (@available(macOS 26.0, *)) {
        _heading.accessibilityRole = NSAccessibilityHeadingRole;
    }
    _heading.accessibilityLabel = _heading.stringValue;
    NSTextField *intro = [NSTextField wrappingLabelWithString:
        @"We’re checking that this is your SAGE before opening your memories. "
         "The dashboard will open automatically."];
    _intro = intro;
    NSTextField *safety = [NSTextField labelWithString:@"What happens to my work?"];
    safety.font = [NSFont boldSystemFontOfSize:17];
    NSTextField *explanation = [NSTextField wrappingLabelWithString:
        @"Closing this app doesn’t stop SAGE or erase saved memories. Unsaved edits may be lost. "
         "After reconnecting, check your latest changes before submitting them again."];
    for (NSTextField *field in @[intro, explanation]) {
        field.font = [NSFont systemFontOfSize:16];
        field.preferredMaxLayoutWidth = 560;
        field.maximumNumberOfLines = 0;
    }
    NSButton *help = [NSButton buttonWithTitle:@"Still waiting? Find help on this computer"
                                      target:self action:@selector(showHelp:)];
    help.accessibilityRole = NSAccessibilityButtonRole;
    help.accessibilityLabel = help.title;
    help.controlSize = NSControlSizeLarge;
    _heading.helpButton = help;
    _heading.nextKeyView = help;
    help.nextKeyView = _heading;

    NSStackView *content = [NSStackView stackViewWithViews:@[_heading, intro, safety, explanation, help]];
    content.orientation = NSUserInterfaceLayoutOrientationVertical;
    content.alignment = NSLayoutAttributeLeading;
    content.spacing = 12;
    [content setCustomSpacing:30 afterView:intro];
    content.translatesAutoresizingMaskIntoConstraints = NO;
    [self addSubview:content];
    [NSLayoutConstraint activateConstraints:@[
        [content.centerXAnchor constraintEqualToAnchor:self.centerXAnchor],
        [content.centerYAnchor constraintEqualToAnchor:self.centerYAnchor],
        [content.widthAnchor constraintEqualToConstant:560],
        [intro.widthAnchor constraintEqualToAnchor:content.widthAnchor],
        [explanation.widthAnchor constraintEqualToAnchor:content.widthAnchor],
    ]];
    return self;
}

// Keep the instructions available if the dashboard becomes ready while reading.
- (void)showHelp:(NSButton *)sender {
    NSWindow *window = sender.window;
    if (!window || window.attachedSheet) return;
    NSAlert *guide = [NSAlert new];
    guide.messageText = @"Find SAGE startup messages";
    guide.informativeText =
        @"In Finder, choose Go → Go to Folder… and enter ~/.sage/logs. Open sage.log to "
         "review recent startup messages. For a custom data folder, use $SAGE_HOME/logs/sage.log.\n\n"
         "If this app normally starts SAGE, close and reopen it once. For a managed SAGE, "
         "contact your administrator instead. Don’t send passwords, recovery keys or unedited logs.";
    [guide addButtonWithTitle:@"Done"];
    [guide beginSheetModalForWindow:window completionHandler:nil];
}
@end

#include <stdbool.h>

static SAGEStartupView *startupPage(NSWindow *window) {
    for (NSView *child in window.contentView.subviews) {
        if ([child isKindOfClass:SAGEStartupView.class]) return (SAGEStartupView *)child;
    }
    return nil;
}

bool sage_startup_show(NSWindow *window) {
    NSView *parent = window.contentView;
    if (!parent) return false;
    if (startupPage(window)) return true;
    SAGEStartupView *page = [[SAGEStartupView alloc] initWithFrame:parent.bounds];
    [parent addSubview:page];
    [page layoutSubtreeIfNeeded];
    if ([window makeFirstResponder:page.heading]) return true;
    [page removeFromSuperview];
    return false;
}

void sage_startup_failed(NSWindow *window) {
    SAGEStartupView *page = startupPage(window);
    if (!page) return;
    page.heading.stringValue = @"SAGE can’t open the dashboard";
    page.heading.accessibilityLabel = page.heading.stringValue;
    page.intro.stringValue = @"Close and reopen this app once. If this happens again, check the startup messages below.";
    NSAccessibilityPostNotification(page.heading, NSAccessibilityValueChangedNotification);
}

void sage_startup_attach(NSView *webView) {
    SAGEStartupView *page = startupPage(webView.window);
    if (!page || page.superview != webView.superview) return;
    webView.hidden = YES;
}

void sage_startup_finish(NSView *webView) {
    NSWindow *window = webView.window;
    SAGEStartupView *page = startupPage(window);
    if (!page || page.superview != webView.superview) return;
    NSResponder *current = window.firstResponder;
    webView.hidden = NO;
    if (!current || current == window ||
        ([current isKindOfClass:NSView.class] && [(NSView *)current isDescendantOf:page])) {
        [window makeFirstResponder:webView];
    }
    [page removeFromSuperview];
}
