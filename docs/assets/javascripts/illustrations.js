(() => {
  const page = document.querySelector(".ckc-analysis, .ckc-experiment-report");
  if (!page) return;

  const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");
  const zoomDuration = 260;
  let active = null;
  const observers = new Map();

  const visibility = new IntersectionObserver(entries => {
    for (const entry of entries) {
      if (!entry.isIntersecting) observers.get(entry.target)?.reset();
    }
  });

  function enhance(image, index) {
    // Preserve authored links, including modifier-click and no-script access.
    // Avoid wrapping a shared link containing text or multiple images.
    const picture = image.closest("picture") || image;
    const authorLink = picture.parentElement.closest("a[href]");
    if (authorLink && (authorLink.children.length !== 1 || authorLink.firstElementChild !== picture ||
        authorLink.textContent.trim() || !/\.(?:png|jpe?g|svg|webp|gif|avif)(?:[?#]|$)/i.test(authorLink.href))) return;
    const source = () => authorLink?.href || image.currentSrc || image.src;
    const link = authorLink || document.createElement("a");
    const content = authorLink || picture;
    const wrapper = document.createElement("span");
    wrapper.className = "illustration-viewer";
    const scroll = document.createElement("span");
    scroll.className = "illustration-scroll";
    scroll.id = `illustration-scroll-${index + 1}`;
    scroll.setAttribute("role", "region");
    scroll.setAttribute("aria-label", image.alt ? `Illustration: ${image.alt}` : "Illustration");
    content.before(wrapper);
    wrapper.append(scroll);
    scroll.append(link);
    if (!authorLink) link.append(picture);
    // Keep a real link so modifier-click and the browser's context menu can
    // open the original, even though a normal activation toggles zoom.
    link.classList.add("illustration-link");
    link.target = "_blank";
    link.rel = "noopener";
    link.href = source();
    link.setAttribute("role", "button");
    link.setAttribute("aria-controls", scroll.id);
    link.setAttribute("aria-label", image.alt ? `Zoom illustration: ${image.alt}` : "Zoom illustration");
    image.draggable = false;

    const isZoomed = () => wrapper.hasAttribute("data-zoomed");
    const state = {reset};
    let gesture = null;
    let suppressClick = false;
    let touch = null;
    let animation = null;
    let closing = false;

    function updateControl() {
      link.setAttribute("aria-pressed", String(isZoomed()));
    }

    function updateSize() {
      if (!image.naturalWidth || !image.naturalHeight) return;
      const declaredWidth = image.getAttribute("width");
      const limit = declaredWidth && /^\d+$/.test(declaredWidth) ? Number(declaredWidth) : image.naturalWidth;
      wrapper.style.setProperty("--illustration-limit", `${limit}px`);
      link.href = source();
      if (!isZoomed()) return;
      const width = scroll.getBoundingClientRect().width;
      const isVector = /\.svg(?:[?#]|$)/i.test(source());
      // HiDPI raster exports can contain two device pixels per CSS pixel.
      // Keep at least a useful enlargement even for already fitted images.
      const nativeWidth = image.naturalWidth / (isVector ? 1 : Math.min(devicePixelRatio || 1, 2));
      const zoomWidth = Math.max(width * 1.65, nativeWidth);
      const value = `${Math.ceil(zoomWidth)}px`;
      if (animation && wrapper.style.getPropertyValue("--illustration-zoom-width") !== value) {
        interruptAnimation();
        if (!isZoomed()) return;
      }
      wrapper.style.setProperty("--illustration-zoom-width", value);
    }

    function cancelAnimation() {
      if (!animation) return;
      animation.onfinish = null;
      animation.cancel();
      animation = null;
      wrapper.removeAttribute("data-animating");
    }

    // Animate the painted image while its final-size layout and scroll
    // offsets are already in place. The viewport and surrounding content
    // never participate in the animation.
    function transformBetween(layout, visual) {
      return `translate(${visual.left - layout.left}px, ${visual.top - layout.top}px) scale(${visual.width / layout.width}, ${visual.height / layout.height})`;
    }

    function animateImage(from, to, done) {
      const current = image.animate(
        [{transform: from, transformOrigin: "0 0"}, {transform: to, transformOrigin: "0 0"}],
        {duration: zoomDuration, easing: "cubic-bezier(.2,.7,.25,1)", fill: "both"},
      );
      animation = current;
      wrapper.setAttribute("data-animating", "");
      current.onfinish = () => {
        if (animation !== current) return;
        cancelAnimation();
        done?.();
      };
    }

    function finishReset() {
      if (!isZoomed()) return;
      const restoreFocus = document.activeElement === scroll;
      cancelAnimation();
      closing = false;
      scroll.scrollTo({left: 0, top: 0, behavior: "instant"});
      wrapper.removeAttribute("data-zoomed");
      wrapper.removeAttribute("data-dragging");
      scroll.removeAttribute("tabindex");
      if (active === state) active = null;
      gesture = null;
      touch = null;
      updateControl();
      if (restoreFocus) link.focus({preventScroll: true});
    }

    function reset(animated = false) {
      if (!isZoomed()) return;
      if (!animated || closing || reducedMotion.matches || typeof image.animate !== "function") {
        finishReset();
        return;
      }
      const visual = image.getBoundingClientRect();
      cancelAnimation();
      const layout = image.getBoundingClientRect();
      const fitted = scroll.getBoundingClientRect();
      closing = true;
      animateImage(transformBetween(layout, visual), transformBetween(layout, fitted), finishReset);
    }

    function interruptAnimation() {
      if (closing) finishReset();
      else cancelAnimation();
    }

    function zoom(point) {
      if (isZoomed() || !image.naturalWidth ||
          (image.hasAttribute("data-adaptive-image") && (!image.dataset.variant || !image.complete))) return;
      const size = scroll.getBoundingClientRect();
      if (!size.width || !size.height) return;
      const fitted = image.getBoundingClientRect();
      const anchor = point || {x: fitted.left + fitted.width / 2, y: fitted.top + fitted.height / 2};
      const fractionX = Math.max(0, Math.min(1, (anchor.x - fitted.left) / fitted.width));
      const fractionY = Math.max(0, Math.min(1, (anchor.y - fitted.top) / fitted.height));
      active?.reset();
      wrapper.style.setProperty("--illustration-ratio", size.width / size.height);
      wrapper.setAttribute("data-zoomed", "");
      scroll.tabIndex = 0;
      active = state;
      updateSize();
      // Keep the selected point under the pointer. The browser clamps the
      // offsets at the image edges, including any visible scrollbars.
      const enlarged = image.getBoundingClientRect();
      scroll.scrollTo({
        left: scroll.scrollLeft + enlarged.left + fractionX * enlarged.width - anchor.x,
        top: scroll.scrollTop + enlarged.top + fractionY * enlarged.height - anchor.y,
        behavior: "instant",
      });
      updateControl();
      if (!reducedMotion.matches && typeof image.animate === "function") {
        animateImage(transformBetween(image.getBoundingClientRect(), fitted), "none");
      }
    }

    function toggleZoom(point) {
      if (closing) {
        finishReset();
        zoom(point);
      } else if (isZoomed()) reset(true);
      else zoom(point);
    }

    link.addEventListener("keydown", event => {
      if (event.key === " " && !event.ctrlKey && !event.metaKey && !event.altKey && !event.shiftKey) {
        event.preventDefault();
        if (!event.repeat) toggleZoom();
      }
    });
    scroll.addEventListener("pointerdown", event => {
      suppressClick = false;
      if (closing) finishReset();
      if (!event.isPrimary || event.button !== 0) return;
      gesture = {id: event.pointerId, type: event.pointerType, x: event.clientX, y: event.clientY,
        left: scroll.scrollLeft, top: scroll.scrollTop, startedAt: performance.now(), moved: false};
    });
    scroll.addEventListener("pointermove", event => {
      if (gesture?.id !== event.pointerId) return;
      if (gesture.type === "mouse" && !(event.buttons & 1)) {
        endGesture(event);
        return;
      }
      const dx = event.clientX - gesture.x;
      const dy = event.clientY - gesture.y;
      if (Math.hypot(dx, dy) > 7) {
        interruptAnimation();
        if (!gesture) return;
        gesture.moved = true;
        suppressClick = true;
      }
      // Touch and pen use native scrolling and scroll chaining. Only mouse
      // dragging needs explicit movement because scrollbars are not touch UI.
      if (gesture.moved && isZoomed() && gesture.type === "mouse") {
        if (!scroll.hasPointerCapture(event.pointerId)) scroll.setPointerCapture(event.pointerId);
        wrapper.setAttribute("data-dragging", "");
        scroll.scrollLeft = gesture.left - dx;
        scroll.scrollTop = gesture.top - dy;
        event.preventDefault();
      }
    });
    function endGesture(event) {
      if (gesture?.id !== event.pointerId) return;
      suppressClick ||= gesture.moved || event.type === "pointercancel" ||
        performance.now() - gesture.startedAt > 500 ||
        scroll.scrollLeft !== gesture.left || scroll.scrollTop !== gesture.top;
      if (scroll.hasPointerCapture(event.pointerId)) scroll.releasePointerCapture(event.pointerId);
      wrapper.removeAttribute("data-dragging");
      gesture = null;
    }
    scroll.addEventListener("pointerup", endGesture);
    scroll.addEventListener("pointercancel", endGesture);
    scroll.addEventListener("dragstart", event => event.preventDefault());

    // Let the browser pan freely inside the image. If it latches onto an
    // exhausted nested scroller, let vertical motion continue on the page.
    scroll.addEventListener("touchstart", event => {
      touch = isZoomed() && event.touches.length === 1
        ? {x: event.touches[0].clientX, y: event.touches[0].clientY, vertical: null}
        : null;
    }, {passive: true});
    scroll.addEventListener("touchmove", event => {
      if (!touch || event.touches.length !== 1 || !isZoomed()) return;
      const {clientX, clientY} = event.touches[0];
      const dx = clientX - touch.x;
      const dy = touch.y - clientY;
      if (touch.vertical === null) {
        if (Math.hypot(dx, dy) < 8) return;
        interruptAnimation();
        if (!touch || !isZoomed()) return;
        touch.vertical = Math.abs(dy) > Math.abs(dx);
      }
      touch.x = clientX;
      touch.y = clientY;
      if (!touch.vertical || !dy) return;
      const atEdge = dy < 0 ? scroll.scrollTop <= 1 :
        scroll.scrollTop + scroll.clientHeight >= scroll.scrollHeight - 1;
      if (!atEdge) return;
      if (event.cancelable) {
        event.preventDefault();
        suppressClick = true;
        window.scrollBy(0, dy);
        return;
      }
      // If native scrolling is already in progress, it may chain without
      // help. Only consume motion when neither scroller moved by the next frame.
      const tracked = touch;
      const pageTop = window.scrollY;
      const imageTop = scroll.scrollTop;
      requestAnimationFrame(() => {
        if (touch === tracked && isZoomed() && window.scrollY === pageTop && scroll.scrollTop === imageTop) {
          window.scrollBy(0, dy);
        }
      });
    }, {passive: false});
    scroll.addEventListener("touchend", () => { touch = null; });
    scroll.addEventListener("touchcancel", () => { touch = null; });
    scroll.addEventListener("keydown", event => {
      if (["ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown", "Home", "End", "PageUp", "PageDown"].includes(event.key)) {
        interruptAnimation();
      }
    });

    scroll.addEventListener("click", event => {
      if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
      if (event.detail && suppressClick) {
        event.preventDefault();
        return;
      }
      event.preventDefault();
      toggleZoom(event.detail ? {x: event.clientX, y: event.clientY} : undefined);
    });

    image.addEventListener("illustration:sourcechange", () => reset());
    image.addEventListener("load", updateSize);
    const resize = new ResizeObserver(updateSize);
    resize.observe(wrapper);
    observers.set(wrapper, state);
    visibility.observe(wrapper);
    updateControl();
    updateSize();
  }

  page.querySelectorAll("img").forEach(enhance);
  document.addEventListener("keydown", event => {
    if (event.key === "Escape" && active) {
      active.reset(true);
      event.preventDefault();
    }
  });
})();
