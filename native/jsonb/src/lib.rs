/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use std::panic;
use std::slice;

// Status codes
const STATUS_OK: i32 = 0;
const STATUS_INVALID_INPUT: i32 = -1;
const STATUS_INVALID_ARG: i32 = -6;
const STATUS_PANIC: i32 = -5;

// Format version tag (1 byte prepended to all stored values)
const FORMAT_VERSION: u8 = 1;

// Maximum nesting depth (default from Java: 1000)
const MAX_NESTING_DEPTH: usize = 1000;

/// Check nesting depth of JSON text without full parsing.
/// Returns true if depth is within limit, false otherwise.
fn check_nesting_depth(text: &str) -> bool {
    let mut depth = 0;
    let mut max_depth = 0;
    let mut in_string = false;
    let mut escape_next = false;

    for ch in text.chars() {
        if escape_next {
            escape_next = false;
            continue;
        }

        match ch {
            '\\' if in_string => escape_next = true,
            '"' => in_string = !in_string,
            '{' | '[' if !in_string => {
                depth += 1;
                if depth > max_depth {
                    max_depth = depth;
                    if max_depth > MAX_NESTING_DEPTH {
                        return false;
                    }
                }
            }
            '}' | ']' if !in_string => {
                if depth > 0 {
                    depth -= 1;
                }
            }
            _ => {}
        }
    }

    true
}

/// Parse JSON text to binary JSONB.
/// Returns STATUS_OK on success, negative status code on error.
/// On success, sets out_ptr and out_len to the allocated result buffer.
/// Caller must free the result with jsonb_free.
#[no_mangle]
pub extern "C" fn jsonb_from_text(
    in_ptr: *const u8,
    in_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let result = panic::catch_unwind(|| {
        // Validate input pointers
        if in_ptr.is_null() || out_ptr.is_null() || out_len.is_null() {
            return STATUS_INVALID_ARG;
        }

        // Safety: caller guarantees in_ptr points to in_len valid bytes
        let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };

        // Convert to UTF-8 string
        let text = match std::str::from_utf8(input) {
            Ok(s) => s,
            Err(_) => return STATUS_INVALID_INPUT,
        };

        // Check nesting depth before parsing
        if !check_nesting_depth(text) {
            return STATUS_INVALID_INPUT;
        }

        // Parse JSON text to JSONB binary
        let jsonb_value = match jsonb::parse_value(text.as_bytes()) {
            Ok(v) => v,
            Err(_) => return STATUS_INVALID_INPUT,
        };

        // Convert to binary format
        let binary = jsonb_value.to_vec();

        // Prepend format version tag
        let mut result_bytes = Vec::with_capacity(1 + binary.len());
        result_bytes.push(FORMAT_VERSION);
        result_bytes.extend_from_slice(&binary);

        // Leak the buffer and return pointer and length
        let boxed = result_bytes.into_boxed_slice();
        let len = boxed.len();
        let ptr = Box::into_raw(boxed) as *mut u8;

        unsafe {
            *out_ptr = ptr;
            *out_len = len;
        }

        STATUS_OK
    });

    result.unwrap_or(STATUS_PANIC)
}

/// Render binary JSONB to JSON text.
/// Returns STATUS_OK on success, negative status code on error.
/// On success, sets out_ptr and out_len to the allocated result buffer.
/// Caller must free the result with jsonb_free.
#[no_mangle]
pub extern "C" fn jsonb_to_text(
    in_ptr: *const u8,
    in_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let result = panic::catch_unwind(|| {
        // Validate input pointers
        if in_ptr.is_null() || out_ptr.is_null() || out_len.is_null() {
            return STATUS_INVALID_ARG;
        }

        if in_len == 0 {
            return STATUS_INVALID_INPUT;
        }

        // Safety: caller guarantees in_ptr points to in_len valid bytes
        let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };

        // Check format version
        if input[0] != FORMAT_VERSION {
            return STATUS_INVALID_INPUT;
        }

        // Skip format version byte
        let binary = &input[1..];

        // Parse binary JSONB
        let jsonb_value = match jsonb::from_slice(binary) {
            Ok(v) => v,
            Err(_) => return STATUS_INVALID_INPUT,
        };

        // Convert to JSON text
        let text = jsonb_value.to_string();
        let text_bytes = text.into_bytes();

        // Leak the buffer and return pointer and length
        let boxed = text_bytes.into_boxed_slice();
        let len = boxed.len();
        let ptr = Box::into_raw(boxed) as *mut u8;

        unsafe {
            *out_ptr = ptr;
            *out_len = len;
        }

        STATUS_OK
    });

    result.unwrap_or(STATUS_PANIC)
}

/// Validate binary JSONB.
/// Returns STATUS_OK if valid, STATUS_INVALID_INPUT if malformed.
#[no_mangle]
pub extern "C" fn jsonb_validate(
    in_ptr: *const u8,
    in_len: usize,
) -> i32 {
    let result = panic::catch_unwind(|| {
        // Validate input pointer
        if in_ptr.is_null() {
            return STATUS_INVALID_ARG;
        }

        if in_len == 0 {
            return STATUS_INVALID_INPUT;
        }

        // Safety: caller guarantees in_ptr points to in_len valid bytes
        let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };

        // Check format version
        if input[0] != FORMAT_VERSION {
            return STATUS_INVALID_INPUT;
        }

        // Skip format version byte
        let binary = &input[1..];

        // Validate by attempting to parse
        match jsonb::from_slice(binary) {
            Ok(_) => STATUS_OK,
            Err(_) => STATUS_INVALID_INPUT,
        }
    });

    result.unwrap_or(STATUS_PANIC)
}

/// Free a buffer allocated by jsonb_from_text or jsonb_to_text.
/// Must be called exactly once for each non-null result buffer.
#[no_mangle]
pub extern "C" fn jsonb_free(ptr: *mut u8, len: usize) {
    if !ptr.is_null() && len > 0 {
        // Safety: ptr was allocated by Box::into_raw with the given length
        unsafe {
            let _ = Box::from_raw(slice::from_raw_parts_mut(ptr, len) as *mut [u8]);
        }
    }
}

// Additional status codes
const STATUS_NOT_FOUND: i32 = -3;

/// Get a JSONB value by key from an object.
/// Returns the value as JSONB, or NOT_FOUND if key doesn't exist.
#[no_mangle]
pub extern "C" fn jsonb_get_by_key(
    in_ptr: *const u8,
    in_len: usize,
    key_ptr: *const u8,
    key_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let result = panic::catch_unwind(|| {
        if in_ptr.is_null() || key_ptr.is_null() || out_ptr.is_null() || out_len.is_null() {
            return STATUS_INVALID_ARG;
        }

        let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };
        let key_bytes = unsafe { slice::from_raw_parts(key_ptr, key_len) };

        if input.is_empty() || input[0] != FORMAT_VERSION {
            return STATUS_INVALID_INPUT;
        }

        let key = match std::str::from_utf8(key_bytes) {
            Ok(s) => s,
            Err(_) => return STATUS_INVALID_INPUT,
        };

        let doc = &input[1..];

        // A non-object (or malformed) document has no keys. Mirror the old
        // as_object() == None path and report invalid input, keeping the
        // not-found status reserved for a genuine missing key.
        if !jsonb::is_object(doc) {
            return STATUS_INVALID_INPUT;
        }

        // Zero-copy raw navigation: walk the jbe binary header, locate the
        // key's JEntry, and return that sub-value already encoded as a
        // standalone jsonb document. No Value tree is built and nothing is
        // re-encoded. The bytes are byte-identical to the old
        // from_slice -> object.get(key) -> to_vec() path because the stored
        // document is canonical, so a nested value is already in the exact
        // form to_vec() would produce.
        let binary = match jsonb::get_by_name(doc, key, false) {
            Some(bytes) => bytes,
            None => return STATUS_NOT_FOUND,
        };

        let mut result_bytes = Vec::with_capacity(1 + binary.len());
        result_bytes.push(FORMAT_VERSION);
        result_bytes.extend_from_slice(&binary);

        let boxed = result_bytes.into_boxed_slice();
        let len = boxed.len();
        let ptr = Box::into_raw(boxed) as *mut u8;

        unsafe {
            *out_ptr = ptr;
            *out_len = len;
        }

        STATUS_OK
    });

    result.unwrap_or(STATUS_PANIC)
}

/// Get element from array by index.
#[no_mangle]
pub extern "C" fn jsonb_get_by_index(
    in_ptr: *const u8,
    in_len: usize,
    index: i32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let result = panic::catch_unwind(|| {
        if in_ptr.is_null() || out_ptr.is_null() || out_len.is_null() {
            return STATUS_INVALID_ARG;
        }

        let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };

        if input.is_empty() || input[0] != FORMAT_VERSION {
            return STATUS_INVALID_INPUT;
        }

        let doc = &input[1..];

        // A non-array (or malformed) document has no indexed elements. Mirror
        // the old as_array() == None path and report invalid input.
        if !jsonb::is_array(doc) {
            return STATUS_INVALID_INPUT;
        }

        // Negative indexes were never valid here; keep the old not-found
        // status for them rather than passing them into the raw accessor.
        if index < 0 {
            return STATUS_NOT_FOUND;
        }

        // Zero-copy raw navigation, same contract as get_by_key: returns the
        // element already encoded as a standalone jsonb document, or None for
        // an out-of-range index. No Value tree, no re-encode.
        let binary = match jsonb::get_by_index(doc, index as usize) {
            Some(bytes) => bytes,
            None => return STATUS_NOT_FOUND,
        };

        let mut result_bytes = Vec::with_capacity(1 + binary.len());
        result_bytes.push(FORMAT_VERSION);
        result_bytes.extend_from_slice(&binary);

        let boxed = result_bytes.into_boxed_slice();
        let len = boxed.len();
        let ptr = Box::into_raw(boxed) as *mut u8;

        unsafe {
            *out_ptr = ptr;
            *out_len = len;
        }

        STATUS_OK
    });

    result.unwrap_or(STATUS_PANIC)
}

/// Check if a contains b.
#[no_mangle]
pub extern "C" fn jsonb_contains(
    a_ptr: *const u8,
    a_len: usize,
    b_ptr: *const u8,
    b_len: usize,
    out_result: *mut u8,
) -> i32 {
    let result = panic::catch_unwind(|| {
        if a_ptr.is_null() || b_ptr.is_null() || out_result.is_null() {
            return STATUS_INVALID_ARG;
        }

        let a_input = unsafe { slice::from_raw_parts(a_ptr, a_len) };
        let b_input = unsafe { slice::from_raw_parts(b_ptr, b_len) };

        if a_input.is_empty() || a_input[0] != FORMAT_VERSION ||
           b_input.is_empty() || b_input[0] != FORMAT_VERSION {
            return STATUS_INVALID_INPUT;
        }

        // Validate both inputs before calling contains
        match jsonb::from_slice(&a_input[1..]) {
            Ok(_) => {},
            Err(_) => return STATUS_INVALID_INPUT,
        };
        match jsonb::from_slice(&b_input[1..]) {
            Ok(_) => {},
            Err(_) => return STATUS_INVALID_INPUT,
        };

        // contains() expects raw binary slices without format version
        let contains = jsonb::contains(&a_input[1..], &b_input[1..]);
        unsafe {
            *out_result = if contains { 1 } else { 0 };
        }

        STATUS_OK
    });

    result.unwrap_or(STATUS_PANIC)
}

/// Check if key exists in object.
#[no_mangle]
pub extern "C" fn jsonb_exists_key(
    in_ptr: *const u8,
    in_len: usize,
    key_ptr: *const u8,
    key_len: usize,
    out_result: *mut u8,
) -> i32 {
    let result = panic::catch_unwind(|| {
        if in_ptr.is_null() || key_ptr.is_null() || out_result.is_null() {
            return STATUS_INVALID_ARG;
        }

        let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };
        let key_bytes = unsafe { slice::from_raw_parts(key_ptr, key_len) };

        if input.is_empty() || input[0] != FORMAT_VERSION {
            return STATUS_INVALID_INPUT;
        }

        // Preserve the old contract: a non-UTF-8 key is invalid input.
        if std::str::from_utf8(key_bytes).is_err() {
            return STATUS_INVALID_INPUT;
        }

        let doc = &input[1..];

        // A non-object (or malformed) document is invalid input, matching the
        // old as_object() == None path.
        if !jsonb::is_object(doc) {
            return STATUS_INVALID_INPUT;
        }

        // Zero-copy raw key probe: walks the jbe header comparing key bytes
        // without materializing a Value tree or extracting the value.
        let exists = jsonb::exists_all_keys(doc, std::iter::once(key_bytes));
        unsafe {
            *out_result = if exists { 1 } else { 0 };
        }

        STATUS_OK
    });

    result.unwrap_or(STATUS_PANIC)
}

/// Get JSONB type name.
#[no_mangle]
pub extern "C" fn jsonb_type_of(
    in_ptr: *const u8,
    in_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let result = panic::catch_unwind(|| {
        if in_ptr.is_null() || out_ptr.is_null() || out_len.is_null() {
            return STATUS_INVALID_ARG;
        }

        let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };

        if input.is_empty() || input[0] != FORMAT_VERSION {
            return STATUS_INVALID_INPUT;
        }

        // Raw header inspection: reads the container header (and, for a
        // scalar container, its single JEntry) to name the type. No Value
        // tree is built. The crate's type_of returns the same strings the
        // old Value-match produced: null/boolean/number/string/array/object.
        let type_name = match jsonb::type_of(&input[1..]) {
            Ok(name) => name,
            Err(_) => return STATUS_INVALID_INPUT,
        };

        let text_bytes = type_name.as_bytes().to_vec();
        let boxed = text_bytes.into_boxed_slice();
        let len = boxed.len();
        let ptr = Box::into_raw(boxed) as *mut u8;

        unsafe {
            *out_ptr = ptr;
            *out_len = len;
        }

        STATUS_OK
    });

    result.unwrap_or(STATUS_PANIC)
}

/// Get array length.
#[no_mangle]
pub extern "C" fn jsonb_array_length(
    in_ptr: *const u8,
    in_len: usize,
    out_length: *mut i64,
) -> i32 {
    let result = panic::catch_unwind(|| {
        if in_ptr.is_null() || out_length.is_null() {
            return STATUS_INVALID_ARG;
        }

        let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };

        if input.is_empty() || input[0] != FORMAT_VERSION {
            return STATUS_INVALID_INPUT;
        }

        // Raw header inspection: the array length lives in the container
        // header's low bits, so this reads one u32 with no Value tree. Returns
        // None for a non-array (or malformed) document, matching the old
        // Value::array_length() == None -> invalid input behavior.
        let length = match jsonb::array_length(&input[1..]) {
            Some(len) => len as i64,
            None => return STATUS_INVALID_INPUT,
        };

        unsafe {
            *out_length = length;
        }

        STATUS_OK
    });

    result.unwrap_or(STATUS_PANIC)
}

/// Get object keys as JSONB array.
#[no_mangle]
pub extern "C" fn jsonb_object_keys(
    in_ptr: *const u8,
    in_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let result = panic::catch_unwind(|| {
        if in_ptr.is_null() || out_ptr.is_null() || out_len.is_null() {
            return STATUS_INVALID_ARG;
        }

        let input = unsafe { slice::from_raw_parts(in_ptr, in_len) };

        if input.is_empty() || input[0] != FORMAT_VERSION {
            return STATUS_INVALID_INPUT;
        }

        // Raw navigation: builds the keys array (a jsonb array of strings)
        // directly from the object's key JEntries and key bytes, with no
        // Value tree and no per-value re-encode. The output is byte-identical
        // to the old Value::object_keys().to_vec() path: both emit an array
        // container header followed by the string keys in stored order.
        // Returns None for a non-object (or malformed) document.
        let binary = match jsonb::object_keys(&input[1..]) {
            Some(bytes) => bytes,
            None => return STATUS_INVALID_INPUT,
        };

        let mut result_bytes = Vec::with_capacity(1 + binary.len());
        result_bytes.push(FORMAT_VERSION);
        result_bytes.extend_from_slice(&binary);

        let boxed = result_bytes.into_boxed_slice();
        let len = boxed.len();
        let ptr = Box::into_raw(boxed) as *mut u8;

        unsafe {
            *out_ptr = ptr;
            *out_len = len;
        }

        STATUS_OK
    });

    result.unwrap_or(STATUS_PANIC)
}
