//! A day that is not packed yet, in memory.

use std::collections::HashMap;

use super::{block, log::Row, Field, FIELDS, MINUTES};

pub(super) struct Day {
    /// By minute, then by the market's id. A minute takes memory once it has
    /// a value.
    slots: Vec<Vec<[f32; 5]>>,
    /// Minutes that came from an exchange's history.
    filled: HashMap<(u32, usize), u16>,
}

impl Day {
    pub fn new() -> Self {
        Self {
            slots: vec![Vec::new(); MINUTES],
            filled: HashMap::new(),
        }
    }

    /// `ids` is one more than the largest id in use. A missing value leaves
    /// the one that is there.
    pub fn store(&mut self, minute: usize, ids: usize, rows: &[Row], filled: bool) {
        let ids = rows
            .iter()
            .map(|(id, _)| *id as usize + 1)
            .fold(ids, usize::max);
        let slot = &mut self.slots[minute];
        if slot.len() < ids {
            slot.reserve_exact(ids - slot.len());
            slot.resize(ids, [f32::NAN; 5]);
        }
        for (id, values) in rows {
            for (field, value) in values.iter().enumerate() {
                if value.is_nan() {
                    continue;
                }
                slot[*id as usize][field] = *value;
                if filled {
                    *self.filled.entry((*id, field)).or_default() += 1;
                }
            }
        }
    }

    pub fn get(&self, minute: usize, id: u32, field: Field) -> f32 {
        self.slots[minute]
            .get(id as usize)
            .map_or(f32::NAN, |values| values[field as usize])
    }

    /// All markets of one minute, by id.
    pub fn slot(&self, minute: usize) -> &[[f32; 5]] {
        &self.slots[minute]
    }

    pub fn series(&self, id: u32, field: Field) -> Box<block::Values> {
        let mut values = block::empty();
        for (minute, value) in values.iter_mut().enumerate() {
            *value = self.get(minute, id, field);
        }
        values
    }

    pub fn market(&self, id: u32) -> [Box<block::Values>; 5] {
        let mut fields = FIELDS.map(|_| block::empty());
        for (minute, slot) in self.slots.iter().enumerate() {
            if let Some(values) = slot.get(id as usize) {
                for (field, value) in fields.iter_mut().zip(values) {
                    field[minute] = *value;
                }
            }
        }
        fields
    }

    pub fn filled(&self, id: u32, field: Field) -> u16 {
        let count = self.filled.get(&(id, field as usize)).copied();
        count.unwrap_or(0).min(MINUTES as u16)
    }
}
