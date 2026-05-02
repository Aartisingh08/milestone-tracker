from datetime import date

import pytest

from milestone_tracker.calendar import BusinessCalendar, federal_holidays, get_calendar, nth_weekday

CAL = get_calendar()

HOLIDAYS_2026 = [
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-05-25", "2026-06-19", "2026-07-03",
    "2026-09-07", "2026-10-12", "2026-11-11", "2026-11-26", "2026-12-25",
]  # fmt: skip


def test_2026_holidays_match_hand_written_list():
    got = sorted(d for d in CAL.holidays if d.year == 2026)
    assert got == [date.fromisoformat(d) for d in HOLIDAYS_2026]


def test_july_4_2026_is_observed_on_friday_the_3rd():
    assert CAL.holidays[date(2026, 7, 3)] == "Independence Day"
    assert date(2026, 7, 4) not in CAL.holidays


def test_2027_weekend_observance_including_the_year_end_spill():
    assert CAL.holidays[date(2027, 6, 18)] == "Juneteenth"  # Saturday the 19th
    assert CAL.holidays[date(2027, 7, 5)] == "Independence Day"  # Sunday the 4th
    assert CAL.holidays[date(2027, 12, 24)] == "Christmas Day"  # Saturday the 25th
    assert CAL.holidays[date(2027, 12, 31)] == "New Year's Day"  # 1 Jan 2028 is a Saturday
    assert len([d for d in CAL.holidays if d.year == 2027]) == 12


def test_nth_weekday_rules():
    assert nth_weekday(2026, 9, 0, 1) == date(2026, 9, 7)
    assert nth_weekday(2026, 5, 0, -1) == date(2026, 5, 25)
    assert nth_weekday(2026, 11, 3, 4) == date(2026, 11, 26)
    assert nth_weekday(2025, 12, 2, -1) == date(2025, 12, 31)


def test_federal_holidays_has_eleven_entries_per_year():
    assert len(federal_holidays(2026)) == 11


def test_third_business_day_after_wed_2026_11_25_is_tue_12_01():
    assert CAL.add_business_days(date(2026, 11, 25), 3) == date(2026, 12, 1)


def test_disclosure_over_labor_day_is_second_business_day():
    app = date(2026, 9, 4)
    assert CAL.business_days_between(app, date(2026, 9, 9)) == 2
    assert CAL.business_days_between(app, date(2026, 9, 11)) == 4


def test_add_business_days_skips_weekends_and_holidays():
    assert CAL.add_business_days(date(2026, 9, 4), 1) == date(2026, 9, 8)
    assert CAL.add_business_days(date(2026, 9, 5), 1) == date(2026, 9, 8)  # from a Saturday
    assert CAL.add_business_days(date(2026, 9, 4), 0) == date(2026, 9, 4)


def test_add_business_days_backwards():
    assert CAL.add_business_days(date(2026, 9, 8), -1) == date(2026, 9, 4)
    assert CAL.add_business_days(date(2026, 9, 6), -1) == date(2026, 9, 4)  # from a Sunday


def test_between_is_antisymmetric_and_zero_on_same_day():
    a, b = date(2026, 6, 15), date(2026, 7, 10)
    assert CAL.business_days_between(a, b) == 17  # 19 weekdays minus Juneteenth and Jul 3
    assert CAL.business_days_between(b, a) == -17
    assert CAL.business_days_between(a, a) == 0


def test_add_then_between_round_trips_for_every_business_day_in_2026():
    d = date(2026, 1, 2)
    while d.year == 2026:
        if CAL.is_business_day(d):
            for n in (1, 3, 7):
                assert CAL.business_days_between(d, CAL.add_business_days(d, n)) == n
        d = date.fromordinal(d.toordinal() + 1)


def test_dates_outside_the_calendar_are_rejected():
    with pytest.raises(ValueError, match="outside the calendar"):
        CAL.is_business_day(date(2028, 1, 3))
    with pytest.raises(ValueError, match="leaves the calendar"):
        CAL.add_business_days(date(2027, 12, 30), 5)


def test_date_dimension_covers_three_years_with_running_business_day_count():
    rows = CAL.date_dimension()
    assert len(rows) == 365 + 365 + 365
    assert rows[0].day == date(2025, 1, 1) and rows[-1].day == date(2027, 12, 31)
    by_day = {r.day: r for r in rows}
    assert by_day[date(2026, 9, 7)].is_holiday and not by_day[date(2026, 9, 7)].is_business_day
    assert by_day[date(2026, 9, 7)].holiday_name == "Labor Day"
    assert by_day[date(2026, 9, 5)].is_weekend
    assert (
        by_day[date(2026, 9, 8)].business_day_count
        == by_day[date(2026, 9, 4)].business_day_count + 1
    )
    assert rows[-1].business_day_count == sum(r.is_business_day for r in rows)


def test_custom_range_calendar():
    small = BusinessCalendar(date(2026, 1, 1), date(2026, 1, 31))
    assert small.add_business_days(date(2026, 1, 16), 1) == date(2026, 1, 20)  # MLK on the 19th
