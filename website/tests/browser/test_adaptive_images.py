"""Check the staged synthetic adaptive publication without starting a server.

Copy the queue-capacity-20261214 example into an isolated production registry
and build it first. Run with Playwright and its Chromium browser.
"""

import argparse
from pathlib import Path

from playwright.sync_api import sync_playwright

from test_illustrations import install_routes, ORIGIN

PUBLICATION = "/experiments/queue-capacity-20261214/"
FULL = "assets/recovery-profile/"


def assert_source(figure, suffix):
    image = figure.locator("img[data-adaptive-image]")
    figure.scroll_into_view_if_needed()
    image.evaluate("(img, expected) => { if (!img.getAttribute('src').endsWith(expected)) throw Error(img.src); }", suffix)
    image.evaluate("img => img.decode()")
    assert figure.locator(".illustration-link").evaluate("a=>a.href") == image.evaluate("img=>img.currentSrc")
    assert image.evaluate("img => img.naturalWidth > 1")
    return image


def wait_variant(page, suffix):
    page.wait_for_function("(suffix) => document.querySelector('.adaptive-illustration img[data-adaptive-image]').getAttribute('src').endsWith(suffix)",
                           arg=suffix)


def exercise(browser, site):
    context = browser.new_context(viewport={"width": 390, "height": 844}, color_scheme="dark",
                                  device_scale_factor=3, reduced_motion="reduce")
    install_routes(context, site)
    page = context.new_page()
    requested = []
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    adaptive_requests = []
    def track(request):
        if "/assets/recovery-profile/" in request.url:
            requested.append(request.url)
        if "/assets/" in request.url and "queue-capacity-20261214" in request.url:
            adaptive_requests.append(request.url)
    page.on("request", track)
    assert page.goto(ORIGIN + PUBLICATION).ok
    full, half, fallback = page.locator(".adaptive-illustration").all()
    image = assert_source(full, FULL + "mobile-dark.png")
    frame = full.locator(".illustration-viewer")
    dark_frame = frame.evaluate("el => [getComputedStyle(el).backgroundColor, getComputedStyle(el).borderTopColor]")
    assert requested == [ORIGIN + PUBLICATION + FULL + "mobile-dark.png"]
    assert_source(half, "recovery-time/dark.png")
    assert_source(fallback, "peak-heap/light.svg")
    assert sorted(adaptive_requests) == sorted(
        ORIGIN + PUBLICATION + asset for asset in
        (FULL + "mobile-dark.png", "assets/recovery-time/dark.png", "assets/peak-heap/light.svg")
    )
    assert half.bounding_box()["y"] < fallback.bounding_box()["y"]

    full.scroll_into_view_if_needed()
    full.locator(".illustration-link").click()
    assert full.locator(".illustration-viewer").get_attribute("data-zoomed") is not None
    # Change Zensical's actual palette while the system palette remains dark.
    page.locator('label[title="Switch to light mode"]:visible').click()
    wait_variant(page, FULL + "mobile-light.png")
    assert_source(full, FULL + "mobile-light.png")
    light_frame = frame.evaluate("el => [getComputedStyle(el).backgroundColor, getComputedStyle(el).borderTopColor]")
    assert light_frame != dark_frame
    assert full.locator(".illustration-viewer").get_attribute("data-zoomed") is None
    assert_source(half, "recovery-time/light.png")
    assert_source(fallback, "peak-heap/light.svg")
    assert image.get_attribute("alt").startswith("Synthetic queue backlog")

    page.set_viewport_size({"width": 1440, "height": 920})
    wait_variant(page, FULL + "desktop-light.png")
    assert_source(full, FULL + "desktop-light.png")
    assert abs(half.bounding_box()["y"]-fallback.bounding_box()["y"]) < 1

    page.locator('label[title="Switch to dark mode"]:visible').click()
    wait_variant(page, FULL + "desktop-dark.png")
    assert_source(full, FULL + "desktop-dark.png")
    assert_source(half, "recovery-time/dark.png")
    assert requested == [ORIGIN + PUBLICATION + FULL + variant for variant in (
        "mobile-dark.png", "mobile-light.png", "desktop-light.png", "desktop-dark.png",
    )], requested

    # A narrow container on a wide desktop still needs the mobile composition.
    full.evaluate("el => el.style.maxWidth = '400px'")
    wait_variant(page, FULL + "mobile-dark.png")
    assert_source(full, FULL + "mobile-dark.png")
    assert adaptive_requests.count(ORIGIN + PUBLICATION + "assets/peak-heap/light.svg") == 1
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    assert not errors, errors
    context.close()


def exercise_rotation(browser, site):
    context = browser.new_context(viewport={"width": 390, "height": 844}, is_mobile=True,
                                  has_touch=True, device_scale_factor=3, color_scheme="dark")
    install_routes(context, site)
    page = context.new_page()
    assert page.goto(ORIGIN + PUBLICATION).ok
    figure = page.locator(".adaptive-illustration").first
    assert_source(figure, FULL + "mobile-dark.png")
    page.set_viewport_size({"width": 844, "height": 390})
    wait_variant(page, FULL + "desktop-dark.png")
    assert_source(figure, FULL + "desktop-dark.png")
    page.set_viewport_size({"width": 390, "height": 844})
    wait_variant(page, FULL + "mobile-dark.png")
    assert_source(figure, FULL + "mobile-dark.png")
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    context.close()


def exercise_delayed_load(browser, site):
    context = browser.new_context(viewport={"width": 390, "height": 844}, color_scheme="dark")
    install_routes(context, site)
    pending = []
    pending_script = []
    target = ORIGIN + PUBLICATION + FULL + "mobile-dark.png"
    context.route(target, lambda route: pending.append(route))
    script = "/assets/javascripts/adaptive-images.js"
    context.route(ORIGIN + script, lambda route: pending_script.append(route))
    page = context.new_page()
    page.goto(ORIGIN + PUBLICATION, wait_until="commit")
    figure = page.locator(".adaptive-illustration").first
    figure.wait_for()
    page.wait_for_function("document.body.dataset.mdColorScheme === 'slate'")
    image = figure.locator("img[data-adaptive-image]")
    page.wait_for_function("getComputedStyle(document.querySelector('[data-adaptive-image]')).aspectRatio === '720 / 780'")
    initial = image.bounding_box()
    for _ in range(100):
        if pending_script:
            break
        page.wait_for_timeout(20)
    assert pending_script
    pending_script[0].fulfill(path=site / script.lstrip("/"), content_type="application/javascript")
    figure.scroll_into_view_if_needed()
    wait_variant(page, FULL + "mobile-dark.png")
    for _ in range(100):
        if pending:
            break
        page.wait_for_timeout(20)
    assert pending, "The selected image was never requested"
    viewport = figure.locator(".illustration-scroll")
    before = viewport.bounding_box()
    pending[0].fulfill(path=site / PUBLICATION.lstrip("/") / FULL / "mobile-dark.png", content_type="image/png")
    figure.locator("img[data-adaptive-image]").evaluate("img=>img.decode()")
    after = viewport.bounding_box()
    assert abs(initial["height"]-after["height"]) < 1, (initial, after)
    assert abs(before["height"]-after["height"]) < 1, (before, after)
    assert abs(before["width"]-after["width"]) < 1, (before, after)
    context.close()


def exercise_no_script(browser, site):
    context = browser.new_context(java_script_enabled=False, viewport={"width": 390, "height": 844},
                                  color_scheme="dark")
    install_routes(context, site)
    page = context.new_page()
    assert page.goto(ORIGIN + PUBLICATION).ok
    for figure in page.locator(".adaptive-illustration").all():
        assert figure.locator(".adaptive-render").is_hidden()
        fallback = figure.locator("noscript img")
        assert fallback.is_visible()
        assert fallback.evaluate("img=>img.complete && !!img.naturalWidth")
        assert figure.locator("figcaption").is_visible()
    assert page.locator(".adaptive-illustration").first.locator("noscript img").get_attribute("src").endswith("desktop-light.png")
    context.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--site-dir", type=Path, required=True)
    site = parser.parse_args().site_dir.resolve()
    with sync_playwright() as pw, pw.chromium.launch() as browser:
        exercise(browser, site)
        exercise_rotation(browser, site)
        exercise_delayed_load(browser, site)
        exercise_no_script(browser, site)
    print("Adaptive illustration selection, loading, zoom and no-script checks passed")


if __name__ == "__main__":
    main()
