//! PostgreSQL ISO values for mirrors explicitly created with text temporals.
//! Integer calendar arithmetic covers PostgreSQL years beyond chrono's range.
use super::{fixed, Invalid, Result, Type};

const DAY: i64 = 86_400_000_000;

fn clock(us: i64) -> String {
    let seconds = us / 1_000_000;
    let mut value = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    let fraction = us % 1_000_000;
    if fraction != 0 {
        value.push_str(format!(".{fraction:06}").trim_end_matches('0'));
    }
    value
}

// Start each year on March 1 so the leap day is the last day of a year.
// 2000-01-01 is 60 days before the first day of the 2000 Gregorian cycle.
fn calendar(days: i64) -> (String, bool) {
    let z = days - 60;
    let era = z.div_euclid(146097);
    let day = z.rem_euclid(146097);
    let y = (day - day / 1460 + day / 36524 - day / 146096) / 365;
    let doy = day - (365 * y + y / 4 - y / 100);
    let m = (5 * doy + 2) / 153;
    let d = doy - (153 * m + 2) / 5 + 1;
    let month = if m < 10 { m + 3 } else { m - 9 };
    let year = 2000 + era * 400 + y + i64::from(month <= 2);
    let bc = year <= 0;
    let year = if bc { 1 - year } else { year };
    (format!("{year:04}-{month:02}-{d:02}"), bc)
}

pub(super) fn format(typ: &Type, b: &[u8]) -> Result<String> {
    let days;
    let mut suffix = String::new();
    if *typ == Type::DATE {
        days = match i32::from_le_bytes(fixed(b)?) {
            i32::MIN => return Ok("-infinity".into()),
            i32::MAX => return Ok("infinity".into()),
            value => i64::from(value),
        };
    } else {
        let us = i64::from_le_bytes(fixed(b)?);
        if *typ == Type::TIME {
            if !(0..=DAY).contains(&us) {
                return Err(Invalid("invalid time"));
            }
            return Ok(clock(us));
        }
        match us {
            i64::MIN => return Ok("-infinity".into()),
            i64::MAX => return Ok("infinity".into()),
            _ => (),
        }
        days = us.div_euclid(DAY);
        suffix.push(' ');
        suffix.push_str(&clock(us.rem_euclid(DAY)));
        if *typ == Type::TIMESTAMPTZ {
            suffix.push_str("+00");
        }
    }
    let (mut value, bc) = calendar(days);
    value.push_str(&suffix);
    if bc {
        value.push_str(" BC");
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn iso_time_preserves_end_of_day_infinities_and_epoch_boundaries() {
        let at = |typ, us: i64| format(&typ, &us.to_le_bytes()).unwrap();
        assert_eq!(at(Type::TIME, DAY), "24:00:00");
        assert!(format(&Type::TIME, &(DAY + 1).to_le_bytes()).is_err());
        assert_eq!(at(Type::TIME, DAY - 1), "23:59:59.999999");
        assert_eq!(at(Type::TIMESTAMP, -1), "1999-12-31 23:59:59.999999");
        assert_eq!(
            at(Type::TIMESTAMPTZ, 59 * DAY + 3000),
            "2000-02-29 00:00:00.003+00"
        );
        assert_eq!(at(Type::TIMESTAMP, i64::MIN), "-infinity");
        assert_eq!(at(Type::TIMESTAMPTZ, i64::MAX), "infinity");
        let date = |n: i32| format(&Type::DATE, &n.to_le_bytes()).unwrap();
        assert_eq!(date(i32::MIN), "-infinity");
        assert_eq!(date(i32::MAX), "infinity");
        assert_eq!(date(0), "2000-01-01");
        assert_eq!(date(-730485), "0001-01-01 BC");
        assert_eq!(date(146097 * 1000), "402000-01-01");
    }
}
