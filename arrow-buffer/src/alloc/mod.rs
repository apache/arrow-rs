// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Defines the low-level [`Allocation`] API for shared memory regions

use std::alloc::Layout;
use std::any::Any;
use std::fmt::{Debug, Formatter};
use std::panic::RefUnwindSafe;
use std::sync::Arc;

mod alignment;

pub use alignment::ALIGNMENT;

/// The owner of an allocation.
/// The trait implementation is responsible for dropping the allocations once no more references exist.
pub trait Allocation: RefUnwindSafe + Send + Sync {
    /// Converts the allocation into an `Any` handle when recovery is supported.
    fn into_any_allocation(self: Arc<Self>) -> Option<Arc<dyn Any + Send + Sync>>
    where
        Self: 'static,
    {
        None
    }
}

impl<T: RefUnwindSafe + Send + Sync> Allocation for T {
    fn into_any_allocation(self: Arc<Self>) -> Option<Arc<dyn Any + Send + Sync>>
    where
        Self: 'static,
    {
        Some(self)
    }
}

/// Mode of deallocating memory regions
pub(crate) enum Deallocation {
    /// An allocation using [`std::alloc`]
    Standard(Layout),
    /// An allocation from an external source like the FFI interface
    /// Deallocation will happen on `Allocation::drop`
    /// The size of the allocation is tracked here separately only
    /// for memory usage reporting via `Array::get_buffer_memory_size`
    Custom(Arc<dyn Allocation>, usize),
}

impl Debug for Deallocation {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            Deallocation::Standard(layout) => {
                write!(f, "Deallocation::Standard {layout:?}")
            }
            Deallocation::Custom(_, size) => {
                write!(f, "Deallocation::Custom {{ capacity: {size} }}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::alloc::Deallocation;

    #[test]
    fn test_size_of_deallocation() {
        assert_eq!(
            std::mem::size_of::<Deallocation>(),
            3 * std::mem::size_of::<usize>()
        );
    }
}
