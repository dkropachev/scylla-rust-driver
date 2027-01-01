#[cfg(test)]
pub(crate) mod test_utils;

pub(crate) mod poll_budget;
pub(crate) mod race;
pub(crate) mod safe_format;
pub(crate) mod stable_order;

pub(crate) mod background_tasks;

/// Stores `value` in `slot`, reusing the slot's allocation if it has one.
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn set_boxed<T>(slot: &mut Option<Box<T>>, value: T) {
    match slot {
        Some(boxed) => **boxed = value,
        None => *slot = Some(Box::new(value)),
    }
}
