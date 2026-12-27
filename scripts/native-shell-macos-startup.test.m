// Run on an unlocked test Mac with scripts/native-shell-macos-startup.test.sh.
// Interact only with our own window and a local WKWebView. No AX permission.
#import <AppKit/AppKit.h>
#import <WebKit/WebKit.h>

extern bool sage_startup_show(NSWindow *);
extern void sage_startup_failed(NSWindow *);
extern void sage_startup_attach(NSView *);
extern void sage_startup_finish(NSView *);

#define REQUIRE(test) do { if (!(test)) { fprintf(stderr, "failed: %s\n", #test); exit(1); } } while (0)

static void spinUntil(const char *phase, BOOL (^condition)(void)) {
    fprintf(stderr, "Checking %s\n", phase);
    NSDate *limit = [NSDate dateWithTimeIntervalSinceNow:5];
    while (!condition() && limit.timeIntervalSinceNow > 0) {
        NSEvent *event = [NSApp nextEventMatchingMask:NSEventMaskAny
            untilDate:[NSDate dateWithTimeIntervalSinceNow:0.01] inMode:NSDefaultRunLoopMode dequeue:YES];
        if (event) [NSApp sendEvent:event];
        [NSApp updateWindows];
    }
    REQUIRE(condition());
}

static NSButton *buttonIn(NSView *view) {
    if ([view isKindOfClass:NSButton.class] &&
        [[(NSButton *)view title] isEqual:@"Still waiting? Find help on this computer"]) {
        return (NSButton *)view;
    }
    for (NSView *child in view.subviews) {
        NSButton *button = buttonIn(child);
        if (button) return button;
    }
    return nil;
}

static void verifyHit(NSView *item) {
    NSView *root = item.window.contentView;
    NSRect frame = [item convertRect:item.bounds toView:root];
    REQUIRE(!item.hiddenOrHasHiddenAncestor && !NSIsEmptyRect(frame));
    REQUIRE(NSContainsRect(root.bounds, frame));
    REQUIRE([[root hitTest:NSMakePoint(NSMidX(frame), NSMidY(frame))] isDescendantOf:item]);
}

int main(void) {
    @autoreleasepool {
        NSApplication *app = NSApplication.sharedApplication;
        [app setActivationPolicy:NSApplicationActivationPolicyRegular];
        [app finishLaunching];
        NSWindow *window = [[NSWindow alloc] initWithContentRect:NSMakeRect(0, 0, 720, 520)
            styleMask:NSWindowStyleMaskTitled | NSWindowStyleMaskResizable
            backing:NSBackingStoreBuffered defer:NO];
        window.title = @"SAGE · Local startup test";
        window.releasedWhenClosed = NO;
        REQUIRE(sage_startup_show(window));
        REQUIRE(sage_startup_show(window));
        REQUIRE(window.contentView.subviews.count == 1);
        [window center];
        [window makeKeyAndOrderFront:nil];
        // No foreground app can yield activation to a command-line test.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
        [app activateIgnoringOtherApps:YES];
#pragma clang diagnostic pop
        spinUntil("window", ^BOOL{ return window.keyWindow; });
        NSInteger original = window.windowNumber;
        NSView *heading = (NSView *)window.firstResponder;
        REQUIRE([heading.accessibilityRole isEqual:NSAccessibilityHeadingRole]);
        REQUIRE([heading.accessibilityLabel isEqual:@"Connecting to SAGE"]);
        REQUIRE(heading.accessibilityFocused);
        NSButton *help = buttonIn(window.contentView);
        REQUIRE(help.enabled && help.target && help.action);
        REQUIRE([help.accessibilityRole isEqual:NSAccessibilityButtonRole]);
        REQUIRE([help.accessibilityLabel isEqual:help.title]);
        for (NSValue *size in @[[NSValue valueWithSize:NSMakeSize(720,520)],
                                [NSValue valueWithSize:NSMakeSize(1180,800)]]) {
            [window setContentSize:size.sizeValue];
            [window.contentView layoutSubtreeIfNeeded];
            verifyHit(heading);
            verifyHit(help);
        }
        NSEvent *tab = [NSEvent keyEventWithType:NSEventTypeKeyDown location:NSZeroPoint
            modifierFlags:0 timestamp:0 windowNumber:window.windowNumber context:nil
            characters:@"\t" charactersIgnoringModifiers:@"\t" isARepeat:NO keyCode:48];
        [window sendEvent:tab];
        REQUIRE(window.firstResponder == help);
        [help performClick:nil];
        spinUntil("help", ^BOOL{ return window.attachedSheet != nil; });
        NSWindow *guide = window.attachedSheet;
        WKWebViewConfiguration *config = [WKWebViewConfiguration new];
        config.websiteDataStore = WKWebsiteDataStore.nonPersistentDataStore;
        WKWebView *web = [[WKWebView alloc] initWithFrame:window.contentView.bounds configuration:config];
        web.autoresizingMask = NSViewWidthSizable | NSViewHeightSizable;
        [window.contentView addSubview:web];
        sage_startup_attach(web);
        REQUIRE(web.hidden && window.contentView.subviews.count == 2);
        [web loadHTMLString:@"<!doctype html><title>Ready</title><h1>Dashboard</h1>" baseURL:nil];
        spinUntil("document", ^BOOL{ return [web.title isEqual:@"Ready"] && !web.loading; });
        sage_startup_finish(web);
        REQUIRE(window.attachedSheet == guide);
        REQUIRE(!web.hidden && !buttonIn(window.contentView));
        [window endSheet:guide];
        spinUntil("sheet close", ^BOOL{ return !window.attachedSheet; });
        sage_startup_finish(web);
        REQUIRE(window.contentView.subviews.count == 1 && web.superview == window.contentView);
        REQUIRE([window.firstResponder isKindOfClass:NSView.class]);
        REQUIRE([(NSView *)window.firstResponder isDescendantOf:web]);
        REQUIRE(window.windowNumber == original);
        [web removeFromSuperview];
        REQUIRE(sage_startup_show(window));
        sage_startup_failed(window);
        REQUIRE([[(NSView *)window.firstResponder accessibilityLabel] isEqual:@"SAGE can’t open the dashboard"]);
        verifyHit(buttonIn(window.contentView));
        [window.contentView addSubview:web];
        sage_startup_attach(web);
        REQUIRE([window makeFirstResponder:nil]);
        REQUIRE(window.firstResponder == window);
        sage_startup_finish(web);
        REQUIRE([window.firstResponder isKindOfClass:NSView.class]);
        REQUIRE([(NSView *)window.firstResponder isDescendantOf:web]);
        [window close];
        puts("PASS startup, keyboard help, handoff on page load, sheet retained, focus returned");
    }
}
