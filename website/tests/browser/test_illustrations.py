"""Browser regression checks against an existing production build, without a server.

Run with a Python environment containing Playwright and its Chromium browser.
"""

import argparse
import mimetypes
from pathlib import Path
from urllib.parse import unquote, urlsplit

from playwright.sync_api import sync_playwright

PUBLICATION = "/experiments/thread-stats-autoscaling-20261215/"
ORIGIN = "http://website.test"


def install_routes(context, site):
    def respond(route):
        path = (site / unquote(urlsplit(route.request.url).path).lstrip("/")).resolve()
        if path.is_dir():
            path /= "index.html"
        if path.is_relative_to(site) and path.is_file():
            route.fulfill(path=path, content_type=mimetypes.guess_type(path)[0] or "application/octet-stream")
        else:
            route.fulfill(status=404)

    context.route(ORIGIN + "/**", respond)


def assert_same_footprint(viewport, before):
    after = viewport.bounding_box()
    for dimension in ("width", "height"):
        assert abs(before[dimension] - after[dimension]) < 1, (before, after)


def frame_geometry(viewer):
    return viewer.evaluate("""el => {
        const bounds = el.getBoundingClientRect();
        const css = getComputedStyle(el);
        return {width: bounds.width, height: bounds.height,
                border: css.borderTopWidth, padding: css.paddingTop,
                radius: css.borderTopLeftRadius, color: css.borderTopColor,
                background: css.backgroundColor};
    }""")



def assert_zoom_anchor(viewport, fitted, x, y):
    enlarged, limits, offsets = viewport.evaluate("""async el => {
        await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
        const bounds = el.querySelector("img").getBoundingClientRect();
        return [{x: bounds.x, y: bounds.y, width: bounds.width, height: bounds.height},
                [el.scrollWidth - el.clientWidth, el.scrollHeight - el.clientHeight],
                [el.scrollLeft, el.scrollTop]];
    }""")
    for axis, dimension, point, offset, limit in zip(
        ("x", "y"), ("width", "height"), (x, y), offsets, limits
    ):
        fraction = (point - fitted[axis]) / fitted[dimension]
        ideal = offset + enlarged[axis] + fraction * enlarged[dimension] - point
        expected = max(0, min(limit, ideal))
        assert abs(offset - expected) < 3, (axis, offset, expected, fitted, enlarged, x, y, limits)


def assert_mouse_drag(page, viewer, viewport):
    viewer.evaluate('el => el.scrollIntoView({block:"center"})')
    viewport.evaluate("el => el.scrollTo((el.scrollWidth-el.clientWidth)/2, (el.scrollHeight-el.clientHeight)/2)")
    bounds = viewport.bounding_box()
    x = bounds["x"] + 3
    y = max(100, min(800, bounds["y"] + bounds["height"] / 2))
    before = viewport.evaluate("el => [el.scrollLeft, el.scrollTop]")
    # Leave the image before the drag threshold, then release outside.
    page.mouse.move(x, y)
    page.mouse.down()
    page.mouse.move(x - 10, y)
    page.mouse.up()
    page.mouse.move(x + 65, y)
    assert viewport.evaluate("el => [el.scrollLeft, el.scrollTop]") == before
    assert viewer.get_attribute("data-dragging") is None

    # A subsequent genuine drag still pans the zoomed graph.
    page.mouse.move(x + 100, y)
    page.mouse.down()
    page.mouse.move(x + 60, y - 25, steps=4)
    page.mouse.up()
    after = viewport.evaluate("el => [el.scrollLeft, el.scrollTop]")
    assert after[0] > before[0] and after[1] > before[1], (before, after)
    assert viewer.get_attribute("data-dragging") is None
    assert viewer.get_attribute("data-zoomed") is not None


def exercise(browser, site, suffix, width, scheme, density):
    context = browser.new_context(viewport={"width": width, "height": 920},
                                  device_scale_factor=density, color_scheme=scheme, reduced_motion="reduce")
    install_routes(context, site)
    page = context.new_page()
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    assert page.goto(ORIGIN + PUBLICATION + suffix).ok
    if suffix:
        assert page.locator(".report-header h1").inner_text() == "Improving Java Application Autoscaling with Thread Stats"
        assert page.locator(".report-metadata dt").count() == 7
        assert page.locator(".ckc-experiment-report h2").first.inner_text().startswith("Experiment goal")
        for heading in ("results-timeline", "measurement-windows"):
            assert page.locator(f"h3#{heading}").count() == 1
        assert page.locator("h4#hpa").count() == 1
        assert page.locator("h4#full-run").count() == 1
        toc = page.locator(".publication-contents" if width < 960 else ".md-sidebar--secondary")
        for child, parent in (("results-timeline", "results"), ("measurement-windows", "results"),
                              ("hpa", "results-timeline"), ("full-run", "measurement-windows")):
            assert toc.locator(f'a[href="#{child}"]').evaluate(
                "el => el.closest('li').parentElement.closest('li').querySelector(':scope > a').hash"
            ) == f"#{parent}"
    viewers = page.locator(".illustration-viewer")
    assert viewers.count() == (5 if suffix else 6)
    viewer = viewers.first
    viewport = viewer.locator(".illustration-scroll")
    image = viewport.locator("img")
    image.evaluate("img => img.decode()")
    toggle = viewer.locator(".illustration-link")
    viewer.evaluate('el => el.scrollIntoView({block:"center"})')
    before = viewport.bounding_box()
    frame = frame_geometry(viewer)
    assert float(frame["border"].removesuffix("px")) > 0
    assert float(frame["padding"].removesuffix("px")) > 0
    assert (float(frame["padding"].removesuffix("px")) < 5) == (width <= 528)
    inner_radius = viewport.evaluate("el => parseFloat(getComputedStyle(el).borderTopLeftRadius)")
    assert abs(float(frame["radius"].removesuffix("px")) -
               inner_radius - float(frame["padding"].removesuffix("px")) -
               float(frame["border"].removesuffix("px"))) < .1
    assert image.evaluate("el => getComputedStyle(el).borderTopWidth === '0px'")
    page_height = page.evaluate("document.documentElement.scrollHeight")
    # Select several different visible portions, not just the image center.
    for fraction_x, fraction_y in ((.22, .28), (.76, .68), (.51, .49)):
        fitted = image.bounding_box()
        top = max(80, fitted["y"])
        bottom = min(900, fitted["y"] + fitted["height"])
        x = round(fitted["x"] + fitted["width"] * fraction_x)
        y = round(top + (bottom - top) * fraction_y)
        page.mouse.click(x, y)
        assert toggle.get_attribute("aria-pressed") == "true"
        assert_zoom_anchor(viewport, fitted, x, y)
        page.keyboard.press("Escape")
    toggle.click()
    assert toggle.get_attribute("aria-pressed") == "true"
    assert viewer.get_attribute("data-animating") is None
    assert_same_footprint(viewport, before)
    assert page.evaluate("document.documentElement.scrollHeight") == page_height
    assert viewport.evaluate("el => el.scrollWidth > el.clientWidth && el.scrollHeight > el.clientHeight")
    assert viewer.locator("button").count() == 0
    assert viewer.locator("a").count() == 1
    if width == 1440:
        assert_mouse_drag(page, viewer, viewport)
    viewport.evaluate("el => el.scrollTo(el.scrollWidth, el.scrollHeight)")
    assert_same_footprint(viewport, before)
    after_frame = frame_geometry(viewer)
    for dimension in ("width", "height"):
        assert abs(after_frame.pop(dimension) - frame.pop(dimension)) < .1
    assert after_frame == frame, (frame, after_frame)
    page.keyboard.press("Escape")
    assert toggle.get_attribute("aria-pressed") == "false"
    assert_same_footprint(viewport, before)

    # Previously, a delayed modal close event could clear the next image.
    other = viewers.nth(1)
    for _ in range(3):
        toggle.click()
        page.keyboard.press("Escape")
        other.locator(".illustration-link").click()
        assert other.locator("img").evaluate("img => img.complete && !!img.naturalWidth")
        page.keyboard.press("Escape")

    assert toggle.evaluate("el => el.href") == image.evaluate("img => img.currentSrc")
    toggle.focus()
    fitted = image.bounding_box()
    page.keyboard.press("Enter")
    assert toggle.get_attribute("aria-pressed") == "true"
    assert_zoom_anchor(viewport, fitted, fitted["x"] + fitted["width"] / 2,
                       fitted["y"] + fitted["height"] / 2)
    page.keyboard.press("Space")
    assert toggle.get_attribute("aria-pressed") == "false"
    toggle.click()
    viewport.evaluate("el => el.scrollTo(0, 0)")
    viewport.focus()
    page.keyboard.press("ArrowRight")
    page.wait_for_function('document.querySelector("[data-zoomed] .illustration-scroll").scrollLeft > 0')
    page.keyboard.press("Escape")
    assert toggle.evaluate("el => el === document.activeElement")
    if width == 1440:
        with context.expect_page() as popup:
            toggle.click(modifiers=["Control"])
        original = popup.value
        original.wait_for_url(image.evaluate("img => img.currentSrc"))
        original.close()
    toggle.click()
    page.locator(".ckc-footer").scroll_into_view_if_needed()
    page.wait_for_function('!document.querySelector("[data-zoomed]")')
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    assert not errors, errors
    context.close()


def exercise_touch(browser, site, suffix):
    context = browser.new_context(viewport={"width": 390, "height": 844},
                                  device_scale_factor=3, is_mobile=True, has_touch=True, reduced_motion="reduce")
    install_routes(context, site)
    page = context.new_page()
    assert page.goto(ORIGIN + PUBLICATION + suffix).ok
    viewer = page.locator(".illustration-viewer").first
    viewport = viewer.locator(".illustration-scroll")
    image = viewport.locator("img")
    toggle = viewer.locator(".illustration-link")
    viewer.evaluate('el => el.scrollIntoView({block:"center"})')
    fitted = image.bounding_box()
    x = round(fitted["x"] + fitted["width"] * .7)
    y = round(fitted["y"] + fitted["height"] * .55)
    page.touchscreen.tap(x, y)
    assert toggle.get_attribute("aria-pressed") == "true"
    assert_zoom_anchor(viewport, fitted, x, y)
    viewport.evaluate("el => el.scrollTo(0, 0)")
    client = context.new_cdp_session(page)

    def swipe(dx, dy):
        bounds = viewport.bounding_box()
        x = bounds["x"] + bounds["width"] * .65
        y = max(110, min(730, bounds["y"] + bounds["height"] * .65))
        client.send("Input.dispatchTouchEvent", {"type": "touchStart", "touchPoints": [{"x": x, "y": y}]})
        for i in range(1, 9):
            client.send("Input.dispatchTouchEvent", {"type": "touchMove", "touchPoints": [
                {"x": x + dx * i / 8, "y": y + dy * i / 8},
            ]})
            page.wait_for_timeout(16)
        client.send("Input.dispatchTouchEvent", {"type": "touchEnd", "touchPoints": []})
        page.wait_for_timeout(330)

    swipe(-85, 0)
    assert viewport.evaluate("el => el.scrollLeft > 0")
    swipe(0, -60)
    assert viewport.evaluate("el => el.scrollTop > 0")
    assert toggle.get_attribute("aria-pressed") == "true"
    # One continuous motion crosses the bottom boundary and scrolls the page.
    viewport.evaluate("el => el.scrollTop = el.scrollHeight - el.clientHeight - 15")
    page.wait_for_timeout(200)
    page_top = page.evaluate("scrollY")
    swipe(0, -65)
    assert page.evaluate("scrollY") > page_top
    viewer.evaluate('el => el.scrollIntoView({block:"center"})')
    bounds = viewport.bounding_box()
    page.touchscreen.tap(bounds["x"] + bounds["width"] * .45, bounds["y"] + bounds["height"] * .5)
    assert toggle.get_attribute("aria-pressed") == "false"
    toggle.tap()
    page.set_viewport_size({"width": 844, "height": 390})
    viewer.evaluate('el => el.scrollIntoView({block:"center"})')
    if toggle.get_attribute("aria-pressed") == "false":
        toggle.tap()
    assert viewport.evaluate("el => el.scrollWidth > el.clientWidth")
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.keyboard.press("Escape")
    assert toggle.get_attribute("aria-pressed") == "false"
    context.close()


def exercise_animation(browser, site, suffix):
    context = browser.new_context(viewport={"width": 390, "height": 844}, reduced_motion="no-preference")
    install_routes(context, site)
    page = context.new_page()
    assert page.goto(ORIGIN + PUBLICATION + suffix).ok
    viewer = page.locator(".illustration-viewer").first
    viewport = viewer.locator(".illustration-scroll")
    image = viewport.locator("img")
    viewer.evaluate('el => el.scrollIntoView({block:"center"})')
    fitted = image.bounding_box()
    before = viewport.bounding_box()
    x = round(fitted["x"] + fitted["width"] * .7)
    y = round(fitted["y"] + fitted["height"] * .6)
    page.mouse.click(x, y)
    assert viewer.get_attribute("data-animating") is not None
    assert image.evaluate("el => el.getAnimations()[0].effect.getTiming().duration") == 260
    # Inspect the painted geometry halfway through the transition.
    image.evaluate("""el => {
        const animation = el.getAnimations()[0];
        animation.pause();
        animation.currentTime = 130;
    }""")
    middle = image.bounding_box()
    assert fitted["width"] < middle["width"] < image.evaluate("el => el.offsetWidth")
    assert_same_footprint(viewport, before)
    assert_zoom_anchor(viewport, fitted, x, y)
    image.evaluate("el => el.getAnimations()[0].play()")
    page.wait_for_function('!document.querySelector("[data-animating]")')
    assert_zoom_anchor(viewport, fitted, x, y)
    page.mouse.click(x, y)
    assert viewer.get_attribute("data-animating") is not None
    image.evaluate("""el => {
        const animation = el.getAnimations()[0];
        animation.pause();
        animation.currentTime = 130;
    }""")
    middle = image.bounding_box()
    assert fitted["width"] < middle["width"] < image.evaluate("el => el.offsetWidth")
    assert_same_footprint(viewport, before)
    image.evaluate("el => el.getAnimations()[0].play()")
    page.wait_for_function('!document.querySelector("[data-zoomed]")')
    assert_same_footprint(viewport, before)

    # Rapidly opening a different viewer cancels the previous transition.
    page.mouse.click(x, y)
    second = page.locator(".illustration-viewer").nth(1)
    second.evaluate('el => el.scrollIntoView({block:"center"})')
    second.locator(".illustration-link").click()
    page.wait_for_function('!document.querySelector("[data-animating]")')
    assert viewer.get_attribute("data-zoomed") is None
    assert second.get_attribute("data-zoomed") is not None
    page.keyboard.press("Escape")
    page.wait_for_function('!document.querySelector("[data-zoomed]")')
    context.close()


def exercise_report_palette(browser, site):
    context = browser.new_context(viewport={"width": 1440, "height": 920}, color_scheme="light")
    install_routes(context, site)
    page = context.new_page()
    assert page.goto(ORIGIN + PUBLICATION + "report/").ok
    chart = page.locator('.ckc-experiment-report img[src$="load-profile.svg"]')
    chart.scroll_into_view_if_needed()
    chart.evaluate("img => img.decode()")
    light = chart.screenshot()
    page.locator('label[title="Switch to dark mode"]:visible').click()
    assert chart.evaluate("img => getComputedStyle(img).colorScheme") == "dark"
    assert chart.screenshot() != light
    page.emulate_media(media="print")
    assert chart.evaluate("img => getComputedStyle(img).colorScheme") == "light"

    standalone = context.new_page()
    assert standalone.goto(chart.evaluate("img => img.currentSrc")).ok
    panel = standalone.locator("svg > rect").first
    paint = "el => getComputedStyle(el).fill"
    light_fill = panel.evaluate(paint)
    standalone.emulate_media(color_scheme="dark")
    assert panel.evaluate(paint) != light_fill
    standalone.emulate_media(media="print")
    assert panel.evaluate(paint) == light_fill
    context.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--site-dir", type=Path, default=Path("build/website/site"))
    site = parser.parse_args().site_dir.resolve()
    with sync_playwright() as pw, pw.chromium.launch() as browser:
        for suffix in ("", "report/"):
            for width, scheme, density in ((320, "dark", 3), (390, "light", 2),
                                           (528, "dark", 2), (529, "light", 2),
                                           (768, "dark", 2), (1440, "light", 1)):
                exercise(browser, site, suffix, width, scheme, density)
            exercise_touch(browser, site, suffix)
            exercise_animation(browser, site, suffix)
            context = browser.new_context(java_script_enabled=False)
            install_routes(context, site)
            page = context.new_page()
            assert page.goto(ORIGIN + PUBLICATION + suffix).ok
            assert page.locator(".illustration-viewer").count() == 0
            assert page.locator(".ckc-analysis img:visible, .ckc-experiment-report img:visible").count() == (5 if suffix else 6)
            context.close()
        exercise_report_palette(browser, site)
    print("Illustration browser regression checks passed")


if __name__ == "__main__":
    main()
