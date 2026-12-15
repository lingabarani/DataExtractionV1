"""Safe policy-compliant Playwright fallback client for rendered public Google Maps profiles."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote_plus

from packages.agents.stage_1_discovery.base_connector import (
    AsyncRateLimiter,
    validate_public_https_url,
)
from packages.agents.stage_1_discovery.google_maps.search_rpc import detect_block_signal
from packages.core.exceptions import BlockedAccessError, ConnectorError
from packages.core.logging import get_logger

_logger = get_logger("packages.agents.stage_1_discovery.google_maps.playwright_client")


@dataclass(frozen=True)
class PlaywrightRenderedPlace:
    """Captured raw HTML & structured DOM payload from a public Google Maps page."""

    raw_html: str
    final_url: str
    structured_payload: dict[str, Any]


class GoogleMapsPlaywrightClient:
    """Bounded Playwright Chromium fallback for publicly visible rendered business profiles.

    Never bypasses CAPTCHA, consent gates, authentication, or anti-bot protections:
    if any block marker is seen in URL or body, raises ``BlockedAccessError`` immediately.
    """

    def __init__(
        self,
        *,
        rate_limit_rps: float = 0.5,
        timeout_ms: int = 20000,
        headless: bool = True,
    ) -> None:
        self._limiter = AsyncRateLimiter(max(0.1, rate_limit_rps))
        self._timeout_ms = max(3000, timeout_ms)
        self._headless = headless

    async def fetch_rendered_place(
        self,
        *,
        place_id: str,
        listing_url: str | None = None,
        business_name: str | None = None,
        address: str | None = None,
        hl: str = "en",
        max_reviews: int = 20,
    ) -> PlaywrightRenderedPlace:
        """Load public place page with Chromium, enforce block guards, and extract DOM fields."""
        lang = "es" if hl.lower().startswith("es") else "en"
        if business_name and business_name.strip():
            query = f"{business_name.strip()} {address.strip() if address else ''}".strip()
            target_url = f"https://www.google.com/maps/search/{quote_plus(query)}/?hl={lang}"
        else:
            target_url = listing_url or f"https://www.google.com/maps/place/?q=place_id:{place_id}&hl={lang}"
            if "hl=" not in target_url:
                sep = "&" if "?" in target_url else "?"
                target_url = f"{target_url}{sep}hl={lang}"
        validate_public_https_url(target_url)
        await self._limiter.acquire()

        try:
            from playwright.async_api import async_playwright
        except Exception as exc:
            raise ConnectorError(
                f"Playwright runtime unavailable for fallback collection: {exc}",
                source_name="google_maps_places",
                retryable=False,
            ) from exc

        try:
            async with async_playwright() as pw:
                browser = await pw.chromium.launch(headless=self._headless)
                try:
                    context = await browser.new_context(
                        locale="es-MX" if lang == "es" else "en-US",
                        user_agent=(
                            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
                        ),
                    )
                    page = await context.new_page()
                    page.set_default_timeout(self._timeout_ms)
                    await page.goto(target_url, wait_until="domcontentloaded")
                    await asyncio.sleep(2.5)

                    # If search opened a multi-result list instead of direct place pane, select top match
                    if await page.locator("button[role='tab']").count() == 0:
                        top_card = page.locator("a.hfpxzc").first
                        if await top_card.count() > 0:
                            await top_card.click()
                            await asyncio.sleep(2.5)

                    raw_html = await page.content()
                    block_sig = detect_block_signal(raw_html, final_url=page.url)
                    if block_sig is not None:
                        raise BlockedAccessError(
                            f"Google Maps Playwright fallback blocked ({block_sig!r}); stopping cleanly.",
                            source_name="google_maps_places",
                            details={"block_signal": block_sig, "place_id": place_id},
                        )

                    # Expand hours fold when present so all weekday hours render cleanly
                    hrs_btn = page.locator('[data-item-id="oh"], button[aria-label*="Hours"]')
                    if await hrs_btn.count() > 0:
                        try:
                            await hrs_btn.first.click()
                            await asyncio.sleep(0.6)
                        except Exception:
                            pass

                    overview: dict[str, Any] = await page.evaluate(
                        """() => {
                            const clean = (s) => s ? s.replace(/[\\uE000-\\uF8FF]/g, '').trim() : null;
                            const txt = (sel) => {
                                const el = document.querySelector(sel);
                                return el ? clean(el.textContent) : null;
                            };
                            const rawH1 = txt('h1');
                            const h1 = (rawH1 && !/^(Results|Resultados)$/i.test(rawH1)) ? rawH1 : null;
                            const catBtn = txt('button[jsaction*="category"]');
                            const descEl = txt('div.PYvSYb');
                            const phoneBtn = document.querySelector('button[data-item-id^="phone:"]');
                            const addrBtn = document.querySelector('button[data-item-id="address"]');
                            const webLink = document.querySelector('a[data-item-id="authority"]');
                            const actionLink = document.querySelector('a[data-item-id^="action:"]');
                            const plusBtn = document.querySelector('button[data-item-id="oloc"]');

                            // Weekly opening hours rows
                            const days = {};
                            const dayNames = ['Monday','Tuesday','Wednesday','Thursday','Friday','Saturday','Sunday','Lunes','Martes','Miércoles','Jueves','Viernes','Sábado','Domingo'];
                            for (const tr of document.querySelectorAll('table tr')) {
                                const cells = Array.from(tr.querySelectorAll('td, th')).map(c => clean(c.textContent)).filter(Boolean);
                                if (cells.length >= 2 && dayNames.some(d => cells[0].toLowerCase().startsWith(d.toLowerCase()))) {
                                    const dayName = cells[0].split(',')[0].trim();
                                    const hoursText = cells.slice(1).join(', ').replace(/\\u202f/g, ' ');
                                    const parts = hoursText.split(/[–-]/).map(x => x.trim());
                                    if (parts.length === 2) {
                                        days[dayName] = [{ opens: parts[0], closes: parts[1] }];
                                    } else {
                                        days[dayName] = [{ opens: hoursText, closes: '' }];
                                    }
                                }
                            }

                            let isOpenNow = null;
                            const ohTxt = clean(document.querySelector('[data-item-id="oh"]')?.textContent) || '';
                            if (/\\bOpen\\b|\\bAbierto\\b/i.test(ohTxt)) isOpenNow = true;
                            else if (/\\bClosed\\b|\\bCerrado\\b/i.test(ohTxt)) isOpenNow = false;

                            const imgs = Array.from(document.querySelectorAll('img[src*="googleusercontent.com"]'))
                                .slice(0, 12)
                                .map((img, i) => ({
                                    photo_id: `pw_img_${i}`,
                                    photo_url: img.getAttribute('src'),
                                    photo_category: 'other',
                                    description: clean(img.getAttribute('alt')) || null,
                                }))
                                .filter(x => x.photo_url);

                            return {
                                business_name: h1,
                                primary_category: catBtn,
                                description: descEl,
                                address: addrBtn ? clean(addrBtn.textContent) : null,
                                phone: phoneBtn ? clean(phoneBtn.textContent) : null,
                                website: webLink ? webLink.getAttribute('href') : null,
                                booking_url: actionLink ? actionLink.getAttribute('href') : null,
                                plus_code: plusBtn ? clean(plusBtn.textContent) : null,
                                opening_hours: Object.keys(days).length ? { days } : null,
                                is_open_now: isOpenNow,
                                media: imgs,
                                _source_format: 'playwright_dom',
                            };
                        }"""
                    )

                    # Extract Reviews tab + rating distribution + bounded scroll pagination
                    reviews: list[dict[str, Any]] = []
                    rating_dist: dict[str, int] = {}
                    reviews_tab_present = False
                    rev_tab = page.locator(
                        'button[role="tab"]:has-text("Reviews"), button[role="tab"]:has-text("Opiniones"), button[role="tab"]:has-text("Reseñas")'
                    )
                    if await rev_tab.count() > 0:
                        reviews_tab_present = True
                        try:
                            await rev_tab.first.click()
                            await asyncio.sleep(2.0)
                            # Bounded scroll to collect up to max_reviews without spamming
                            scroll_rounds = min(3, max(1, (max_reviews + 9) // 10 - 1))
                            for _ in range(scroll_rounds):
                                cur_cnt = await page.locator("div[data-review-id]").count()
                                if cur_cnt >= max_reviews:
                                    break
                                await page.evaluate(
                                    """() => {
                                        const pane = document.querySelector('div.m6QErb.DxyBCb.kA9KIf.dS8AEf');
                                        if (pane) pane.scrollBy(0, pane.scrollHeight);
                                    }"""
                                )
                                await asyncio.sleep(1.0)

                            rev_data: dict[str, Any] = await page.evaluate(
                                """(maxRevs) => {
                                    const clean = (s) => s ? s.replace(/[\\uE000-\\uF8FF]/g, '').trim() : null;
                                    const dist = {};
                                    for (const tr of document.querySelectorAll('tr[aria-label*="star"], tr[aria-label*="estrella"]')) {
                                        const lbl = tr.getAttribute('aria-label') || '';
                                        const m = lbl.match(/(\\d)\\s*(?:stars?|estrellas?)[,\\s]+([\\d,\\.]+)/i);
                                        if (m) {
                                            dist[m[1]] = parseInt(m[2].replace(/[,\\.]/g, ''), 10);
                                        }
                                    }
                                    const seen = new Set();
                                    const out = [];
                                    for (const node of document.querySelectorAll('div[data-review-id]')) {
                                        const rid = node.getAttribute('data-review-id');
                                        if (!rid || seen.has(rid)) continue;
                                        seen.add(rid);
                                        const starAria = node.querySelector('[role="img"][aria-label*="star"], [role="img"][aria-label*="estrella"]')?.getAttribute('aria-label') || '';
                                        const sm = starAria.match(/([0-9]+(?:\\.[0-9]+)?)/);
                                        const reviewerPhotos = Array.from(node.querySelectorAll('button[data-photo-index]'))
                                            .map(b => b.getAttribute('style') || '')
                                            .map(st => { const m = st.match(/url\\("?([^"\\)]+)"?\\)/); return m ? m[1] : null; })
                                            .filter(Boolean);
                                        const ownerBlock = node.querySelector('.CDe7pd');
                                        const ownerText = ownerBlock ? clean(ownerBlock.querySelector('.wiI7pd')?.textContent || ownerBlock.textContent) : null;
                                        const likesTxt = clean(node.querySelector('span.pkWtMe')?.textContent);
                                        out.push({
                                            review_id: rid,
                                            reviewer_name: clean(node.querySelector('.d4r55')?.textContent),
                                            reviewer_profile_url: node.querySelector('button[data-href]')?.getAttribute('data-href') || null,
                                            review_text: clean(node.querySelector('.wiI7pd')?.textContent),
                                            star_rating: sm ? parseFloat(sm[1]) : null,
                                            relative_time: clean(node.querySelector('.rsqaWe')?.textContent),
                                            likes_count: likesTxt && /^\\d+$/.test(likesTxt) ? parseInt(likesTxt, 10) : null,
                                            owner_response: ownerText,
                                            reviewer_photos: reviewerPhotos,
                                        });
                                        if (out.length >= maxRevs) break;
                                    }
                                    return { dist, reviews: out };
                                }""",
                                max_reviews,
                            )
                            reviews = list(rev_data.get("reviews") or [])
                            rating_dist = dict(rev_data.get("dist") or {})
                        except Exception as rev_exc:
                            _logger.warning(
                                "Playwright reviews tab scrape partial fallback error: %s",
                                rev_exc,
                            )

                    # Extract About tab grouped attributes & Menu/Services/Products tabs when present
                    attributes: list[dict[str, str]] = []
                    services: list[dict[str, Any]] = []
                    products: list[dict[str, Any]] = []
                    questions_answers: list[dict[str, Any]] = []

                    try:
                        questions_answers = await page.evaluate(
                            """() => {
                                const clean = (s) => s ? s.replace(/[\\uE000-\\uF8FF]/g, '').trim() : null;
                                const out = [];
                                for (const q of document.querySelectorAll('div[data-question-id]')) {
                                    const qText = clean(q.querySelector('[data-question-text], .M77dve, span')?.textContent);
                                    const aText = clean(q.querySelector('[data-answer-text], .wiI7pd')?.textContent);
                                    if (qText) {
                                        out.push({
                                            question_id: q.getAttribute('data-question-id'),
                                            question: qText,
                                            answer: aText,
                                        });
                                    }
                                }
                                return out;
                            }"""
                        )
                    except Exception:
                        questions_answers = []

                    svc_tab = page.locator(
                        'button[role="tab"]:has-text("Services"), button[role="tab"]:has-text("Menu"), button[role="tab"]:has-text("Servicios"), button[role="tab"]:has-text("Menú")'
                    )
                    if await svc_tab.count() > 0:
                        try:
                            await svc_tab.first.click()
                            await asyncio.sleep(1.0)
                            svc_rows: list[dict[str, Any]] = await page.evaluate(
                                """() => {
                                    const clean = (s) => s ? s.replace(/[\\uE000-\\uF8FF]/g, '').trim() : null;
                                    const out = [];
                                    const seen = new Set();
                                    for (const node of document.querySelectorAll('div[role="main"] div[data-item-id], div[role="region"] li, div.m6QErb div.fontBodyMedium')) {
                                        const name = clean(node.querySelector('.fontTitleSmall, .fontBodyLarge, span')?.textContent || node.textContent);
                                        if (!name || name.length > 120 || seen.has(name.toLowerCase())) continue;
                                        seen.add(name.toLowerCase());
                                        const desc = clean(node.querySelector('.fontBodySmall')?.textContent);
                                        out.push({
                                            service_name: name,
                                            service_category: 'Menu/Services',
                                            service_description: desc && desc !== name ? desc : null,
                                        });
                                        if (out.length >= 50) break;
                                    }
                                    return out;
                                }"""
                            )
                            services.extend(svc_rows)
                        except Exception:
                            pass

                    prod_tab = page.locator(
                        'button[role="tab"]:has-text("Products"), button[role="tab"]:has-text("Productos")'
                    )
                    if await prod_tab.count() > 0:
                        try:
                            await prod_tab.first.click()
                            await asyncio.sleep(1.0)
                            prod_rows: list[dict[str, Any]] = await page.evaluate(
                                """() => {
                                    const clean = (s) => s ? s.replace(/[\\uE000-\\uF8FF]/g, '').trim() : null;
                                    const out = [];
                                    const seen = new Set();
                                    for (const node of document.querySelectorAll('div[role="main"] div[data-item-id], div[role="region"] div[role="listitem"]')) {
                                        const name = clean(node.querySelector('.fontTitleSmall, .fontBodyMedium')?.textContent);
                                        if (!name || seen.has(name.toLowerCase())) continue;
                                        seen.add(name.toLowerCase());
                                        const price = clean(node.querySelector('span[aria-label*="$"], .fontBodySmall')?.textContent);
                                        out.push({
                                            product_name: name,
                                            product_category: 'Products',
                                            price_text: price,
                                            is_menu_item: false,
                                        });
                                        if (out.length >= 50) break;
                                    }
                                    return out;
                                }"""
                            )
                            products.extend(prod_rows)
                        except Exception:
                            pass

                    about_tab = page.locator(
                        'button[role="tab"]:has-text("About"), button[role="tab"]:has-text("Acerca de"), button[role="tab"]:has-text("Información")'
                    )
                    if await about_tab.count() > 0:
                        try:
                            await about_tab.first.click()
                            await asyncio.sleep(1.2)
                            attributes = await page.evaluate(
                                """() => {
                                    const clean = (s) => s ? s.replace(/[\\uE000-\\uF8FF]/g, '').trim() : null;
                                    const attrs = [];
                                    const seen = new Set();
                                    const sections = document.querySelectorAll('div[role="region"] div.iP2t7d, div[role="main"] div.iP2t7d');
                                    if (sections.length > 0) {
                                        for (const sec of sections) {
                                            const grp = clean(sec.querySelector('h2')?.textContent) || 'General';
                                            for (const li of sec.querySelectorAll('li')) {
                                                const k = clean(li.textContent);
                                                if (!k) continue;
                                                const key = grp.toLowerCase() + '|' + k.toLowerCase();
                                                if (seen.has(key)) continue;
                                                seen.add(key);
                                                attrs.push({ attribute_group: grp, attribute_key: k, attribute_value: 'True' });
                                            }
                                        }
                                    } else {
                                        let curGroup = 'General';
                                        for (const el of document.querySelectorAll('div[role="region"] h2, div[role="region"] li')) {
                                            if (el.tagName === 'H2') {
                                                curGroup = clean(el.textContent) || 'General';
                                            } else {
                                                const k = clean(el.textContent);
                                                if (!k) continue;
                                                const key = curGroup.toLowerCase() + '|' + k.toLowerCase();
                                                if (seen.has(key)) continue;
                                                seen.add(key);
                                                attrs.push({ attribute_group: curGroup, attribute_key: k, attribute_value: 'True' });
                                            }
                                        }
                                    }
                                    return attrs;
                                }"""
                            )
                        except Exception:
                            pass

                    merged_payload = dict(overview or {})
                    merged_payload["reviews"] = reviews
                    merged_payload["rating_distribution"] = rating_dist
                    merged_payload["attributes"] = attributes
                    merged_payload["services"] = services
                    merged_payload["products"] = products
                    merged_payload["questions_answers"] = questions_answers
                    merged_payload["_reviews_tab_checked"] = True
                    merged_payload["_reviews_tab_present"] = reviews_tab_present

                    return PlaywrightRenderedPlace(
                        raw_html=raw_html,
                        final_url=page.url,
                        structured_payload=merged_payload,
                    )
                finally:
                    await browser.close()
        except BlockedAccessError:
            raise
        except Exception as exc:
            raise ConnectorError(
                f"Playwright fallback failed for {place_id}: {exc}",
                source_name="google_maps_places",
                retryable=True,
            ) from exc
