import { expect, test } from "@playwright/test";

test.describe("Google Maps Stage 1 Deep Extraction Dashboard", () => {
  test("displays deep extraction counters and expands 12-section business detail view", async ({
    page,
  }) => {
    const sampleBusinessId = "11111111-1111-1111-1111-111111111111";

    await page.route("**/api/v1/google-maps/storage*", async (route) => {
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          total_businesses: 1,
          countries: [
            {
              country_code: "US",
              country_name: "USA",
              business_count: 1,
              states: [
                {
                  state_code: "TX",
                  state_name: "Texas",
                  business_count: 1,
                  categories: [
                    {
                      category_id: "CAT010",
                      category_name: "Manufacturing",
                      business_count: 1,
                    },
                  ],
                },
              ],
            },
          ],
          records: [
            {
              id: sampleBusinessId,
              run_id: "run-pw-deep",
              country_code: "US",
              state_code: "TX",
              state_name: "Texas",
              category_id: "CAT010",
              category_name: "Manufacturing",
              subcategory_id: "manufacturing",
              subcategory_name: "Manufacturing",
              place_id: "gmaps_us_tx_001",
              business_name: "Lone Star Precision Manufacturing LLC",
              primary_category: "Machine Shop",
              address: "1420 Industrial Blvd, Austin, TX 78745, USA",
              city: "Austin",
              phone: "+1-512-555-0141",
              website: "https://lonestarprecision.example.com",
              rating: 4.7,
              review_count: 3,
              services: ["5-Axis CNC Milling", "CMM Quality Inspection"],
              detail_extraction_status: "partial",
              completeness_percent: 80,
              reviews_collected: 3,
              services_collected: 2,
              photos_indexed: 2,
              collected_at: "2026-12-12T00:00:00Z",
            },
          ],
          deep_counters: {
            businesses_discovered: 1,
            businesses_with_details: 1,
            businesses_partially_extracted: 1,
            businesses_fully_extracted: 0,
            reviews_collected: 3,
            services_collected: 2,
            photos_indexed: 2,
            failed_extraction_tasks: 0,
            blocked_requests: 0,
          },
        }),
      });
    });

    await page.route(
      `**/api/v1/google-maps/businesses/${sampleBusinessId}`,
      async (route) => {
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            id: sampleBusinessId,
            run_id: "run-pw-deep",
            country_code: "US",
            state_code: "TX",
            state_name: "Texas",
            category_id: "CAT010",
            category_name: "Manufacturing",
            subcategory_id: "manufacturing",
            subcategory_name: "Manufacturing",
            place_id: "gmaps_us_tx_001",
            cid: "100001",
            ftid: null,
            business_name: "Lone Star Precision Manufacturing LLC",
            primary_category: "Machine Shop",
            additional_categories: ["CNC Machining Service"],
            description: "ISO 9001 certified CNC precision machining.",
            business_type: "Industrial Manufacturer",
            business_status: "OPERATIONAL",
            establishment_info: null,
            listing_url: "https://maps.google.com/?cid=100001",
            address: "1420 Industrial Blvd, Austin, TX 78745, USA",
            street_address: "1420 Industrial Blvd",
            street_number: "1420",
            street_name: "Industrial Blvd",
            city: "Austin",
            county_district: "Travis County",
            postal_code: "78745",
            latitude: 30.2241,
            longitude: -97.7689,
            location_map_url: null,
            plus_code: "66F4+JC Austin, Texas",
            branch_info: null,
            phone: "+1-512-555-0141",
            additional_phones: [],
            international_phone: "+1 512-555-0141",
            website: "https://lonestarprecision.example.com",
            appointment_url: null,
            booking_url: null,
            contact_url: "https://lonestarprecision.example.com/rfq",
            emails: [],
            opening_hours: { days: { Monday: [{ opens: "07:00", closes: "18:00" }] } },
            timezone: "America/Chicago",
            is_open_now: true,
            temporarily_closed: false,
            permanently_closed: false,
            special_hours: [],
            holiday_hours: [],
            price_info: null,
            rating: 4.7,
            review_count: 3,
            rating_distribution: { "5": 2, "4": 1 },
            popular_times: null,
            live_busyness: null,
            questions_answers: [],
            highlights: ["ISO 9001:2015 Certified"],
            announcements: [],
            related_businesses: [],
            detail_extraction_status: "partial",
            completeness_percent: 80,
            section_statuses: { business_details: "completed", reviews: "completed" },
            extraction_metrics: { reviews_collected: 3 },
            raw_observation_id: "22222222-2222-2222-2222-222222222222",
            detail_raw_observation_id: "33333333-3333-3333-3333-333333333333",
            collected_at: "2026-12-12T00:00:00Z",
            extracted_at: "2026-12-12T00:01:00Z",
            reviews: [
              {
                id: "rev-1",
                review_id: "rev_tx001_01",
                reviewer_name: "R. Alvarez",
                reviewer_profile_url: null,
                reviewer_profile_id: null,
                review_text: "Delivered 500 titanium brackets ahead of schedule.",
                star_rating: 5,
                published_at: "2026-11-10T15:00:00Z",
                relative_time: "1 month ago",
                review_language: "en",
                reviewer_photos: [],
                likes_count: 4,
                owner_response: "Appreciate our ongoing aerospace partnership!",
                owner_response_date: null,
                review_url: null,
                page_number: 1,
              },
            ],
            services: [
              {
                id: "svc-1",
                service_name: "5-Axis CNC Milling",
                service_description: "Tight tolerance production runs",
                service_category: "Machining",
                price_info: null,
                service_url: null,
                booking_info: null,
              },
            ],
            products: [],
            attributes: [
              {
                id: "attr-1",
                attribute_group: "Parking",
                attribute_key: "Free on-site parking",
                attribute_value: "True",
              },
            ],
            media: [
              {
                id: "med-1",
                photo_id: "tx001_ext_1",
                photo_url: "https://lonestarprecision.example.com/media/facility.jpg",
                photo_category: "exterior",
                description: "Austin fabrication plant",
                source_name: "google_maps_places",
              },
            ],
            section_checkpoints: [
              {
                section_name: "reviews",
                status: "completed",
                available_records: 3,
                collected_records: 3,
                pages_processed: 2,
                failed_pages: 0,
                next_cursor_token: null,
                retry_count: 0,
                last_error: null,
                last_collected_at: "2026-12-12T00:01:00Z",
              },
            ],
            provenance: [
              {
                field_name: "business_name",
                source_key: "google_maps_places",
                observation_id: "33333333-3333-3333-3333-333333333333",
                extraction_version: "gmaps_detail_v1",
                confidence: 1,
                observed_at: "2026-12-12T00:01:00Z",
              },
            ],
          }),
        });
      },
    );

    await page.goto("/google-maps");
    await expect(
      page.getByRole("heading", { name: "Google Maps Stage 1", exact: true }),
    ).toBeVisible();
    await expect(page.getByText("80%")).toBeVisible();
    await expect(page.getByText("Lone Star Precision Manufacturing LLC")).toBeVisible();

    await page.getByRole("button", { name: /Lone Star Precision Manufacturing LLC/ }).click();
    await expect(page.getByText("1. Basic Information")).toBeVisible();
    await expect(page.getByText("6. Customer Reviews (1)")).toBeVisible();
    await expect(page.getByText("Delivered 500 titanium brackets ahead of schedule.")).toBeVisible();
    await expect(page.getByText("12. Extraction History")).toBeVisible();
  });
});
