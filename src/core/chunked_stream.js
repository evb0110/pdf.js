/* Copyright 2012 Mozilla Foundation
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/* EVB Viewer fork modification. See README.md and FORK_PROVENANCE.json. */

import { arrayBuffersToBytes, MissingDataException } from "./core_utils.js";
import { assert } from "../shared/util.js";
import { MathClamp } from "../shared/math_clamp.js";
import { Stream } from "./stream.js";

class ChunkedStream extends Stream {
  progressiveDataLength = 0;

  _lastSuccessfulEnsureByteChunk = -1; // Single-entry cache

  _loadedChunks = new Set();

  _storedChunks = new Map();

  constructor(length, chunkSize, manager) {
    super(
      /* arrayBuffer = */ new Uint8Array(0),
      /* start = */ 0,
      /* length = */ 0,
      /* dict = */ null
    );

    this.end = length;
    this.chunkSize = chunkSize;
    this.numChunks = Math.ceil(length / chunkSize);
    this.manager = manager;
  }

  _storeBytes(begin, bytes) {
    let sourceOffset = 0;
    while (sourceOffset < bytes.length) {
      const position = begin + sourceOffset;
      const chunk = Math.floor(position / this.chunkSize);
      const chunkBegin = chunk * this.chunkSize;
      const chunkLength = Math.min(this.chunkSize, this.end - chunkBegin);
      const targetOffset = position - chunkBegin;
      const copyLength = Math.min(
        bytes.length - sourceOffset,
        chunkLength - targetOffset
      );
      let target = this._storedChunks.get(chunk);
      if (!target) {
        if (
          targetOffset === 0 &&
          sourceOffset === 0 &&
          copyLength === chunkLength &&
          copyLength === bytes.byteLength &&
          bytes.byteOffset === 0 &&
          bytes.byteLength === bytes.buffer.byteLength
        ) {
          target = bytes;
        } else {
          target = new Uint8Array(chunkLength);
          target.set(
            bytes.subarray(sourceOffset, sourceOffset + copyLength),
            targetOffset
          );
        }
        this._storedChunks.set(chunk, target);
      } else {
        target.set(
          bytes.subarray(sourceOffset, sourceOffset + copyLength),
          targetOffset
        );
      }
      sourceOffset += copyLength;
    }
  }

  _getStoredByte(pos) {
    const chunk = Math.floor(pos / this.chunkSize);
    const bytes = this._storedChunks.get(chunk);
    if (!bytes) {
      throw new MissingDataException(pos, pos + 1);
    }
    return bytes[pos - chunk * this.chunkSize];
  }

  _getStoredRange(begin, end) {
    if (begin >= end) {
      return new Uint8Array(0);
    }
    const beginChunk = Math.floor(begin / this.chunkSize);
    const endChunk = Math.floor((end - 1) / this.chunkSize);
    if (beginChunk === endChunk) {
      const bytes = this._storedChunks.get(beginChunk);
      if (!bytes) {
        throw new MissingDataException(begin, end);
      }
      const chunkBegin = beginChunk * this.chunkSize;
      return bytes.subarray(begin - chunkBegin, end - chunkBegin);
    }
    const result = new Uint8Array(end - begin);
    let resultOffset = 0;
    for (let chunk = beginChunk; chunk <= endChunk; chunk++) {
      const bytes = this._storedChunks.get(chunk);
      if (!bytes) {
        throw new MissingDataException(begin, end);
      }
      const chunkBegin = chunk * this.chunkSize;
      const copyBegin = Math.max(begin, chunkBegin) - chunkBegin;
      const copyEnd = Math.min(end, chunkBegin + bytes.length) - chunkBegin;
      result.set(bytes.subarray(copyBegin, copyEnd), resultOffset);
      resultOffset += copyEnd - copyBegin;
    }
    return result;
  }

  // If a particular stream does not implement one or more of these methods,
  // an error should be thrown.
  getMissingChunks() {
    const chunks = [];
    for (let chunk = 0, n = this.numChunks; chunk < n; ++chunk) {
      if (!this._loadedChunks.has(chunk)) {
        chunks.push(chunk);
      }
    }
    return chunks;
  }

  get numChunksLoaded() {
    return this._loadedChunks.size;
  }

  get isDataLoaded() {
    return this.numChunksLoaded === this.numChunks;
  }

  onReceiveData(begin, chunk) {
    const chunkSize = this.chunkSize;
    if (begin % chunkSize !== 0) {
      throw new Error(`Bad begin offset: ${begin}`);
    }

    // Using `this.length` is inaccurate here since `this.start` can be moved
    // (see the `moveStart` method).
    const end = begin + chunk.byteLength;
    if (end > this.end) {
      throw new Error(`Bad end offset: ${end}`);
    }
    if (end % chunkSize !== 0 && end !== this.end) {
      throw new Error(`Bad end offset: ${end}`);
    }

    if (typeof PDFJSDev === "undefined" || PDFJSDev.test("TESTING")) {
      assert(
        chunk instanceof ArrayBuffer,
        "onReceiveData - expected an ArrayBuffer."
      );
    }
    this._storeBytes(begin, new Uint8Array(chunk));
    const beginChunk = Math.floor(begin / chunkSize);
    const endChunk = Math.floor((end - 1) / chunkSize) + 1;

    for (let curChunk = beginChunk; curChunk < endChunk; ++curChunk) {
      // Since a value can only occur *once* in a `Set`, there's no need to
      // manually check `Set.prototype.has()` before adding the value here.
      this._loadedChunks.add(curChunk);
    }
  }

  onReceiveProgressiveData(data) {
    let position = this.progressiveDataLength;
    const beginChunk = Math.floor(position / this.chunkSize);

    if (typeof PDFJSDev === "undefined" || PDFJSDev.test("TESTING")) {
      assert(
        data instanceof ArrayBuffer,
        "onReceiveProgressiveData - expected an ArrayBuffer."
      );
    }
    if (position + data.byteLength > this.end) {
      throw new Error(
        `Bad progressive data end offset: ${position + data.byteLength}`
      );
    }
    this._storeBytes(position, new Uint8Array(data));
    position += data.byteLength;
    this.progressiveDataLength = position;
    const endChunk =
      position >= this.end
        ? this.numChunks
        : Math.floor(position / this.chunkSize);

    for (let curChunk = beginChunk; curChunk < endChunk; ++curChunk) {
      // Since a value can only occur *once* in a `Set`, there's no need to
      // manually check `Set.prototype.has()` before adding the value here.
      this._loadedChunks.add(curChunk);
    }
  }

  ensureByte(pos) {
    if (pos < this.progressiveDataLength) {
      return;
    }

    const chunk = Math.floor(pos / this.chunkSize);
    if (chunk > this.numChunks) {
      return;
    }
    const isLoaded = this._loadedChunks.has(chunk);
    if (chunk === this._lastSuccessfulEnsureByteChunk && isLoaded) {
      return;
    }

    if (!isLoaded) {
      throw new MissingDataException(pos, pos + 1);
    }
    this._lastSuccessfulEnsureByteChunk = chunk;
  }

  ensureRange(begin, end) {
    if (begin >= end) {
      return;
    }
    if (end <= this.progressiveDataLength) {
      return;
    }

    const beginChunk = Math.floor(begin / this.chunkSize);
    if (beginChunk > this.numChunks) {
      return;
    }
    const endChunk = Math.min(
      Math.floor((end - 1) / this.chunkSize) + 1,
      this.numChunks
    );
    for (let chunk = beginChunk; chunk < endChunk; ++chunk) {
      if (!this._loadedChunks.has(chunk)) {
        throw new MissingDataException(begin, end);
      }
    }
  }

  nextEmptyChunk(beginChunk) {
    const numChunks = this.numChunks;
    for (let i = 0; i < numChunks; ++i) {
      const chunk = (beginChunk + i) % numChunks; // Wrap around to beginning.
      if (!this._loadedChunks.has(chunk)) {
        return chunk;
      }
    }
    return null;
  }

  hasChunk(chunk) {
    return this._loadedChunks.has(chunk);
  }

  getByte() {
    const pos = this.pos;
    if (pos >= this.end) {
      return -1;
    }
    if (pos >= this.progressiveDataLength) {
      this.ensureByte(pos);
    }
    const byte = this._getStoredByte(pos);
    this.pos++;
    return byte;
  }

  getBytes(length) {
    const pos = this.pos;
    const endPos = !length ? this.end : Math.min(pos + length, this.end);
    if (endPos > this.progressiveDataLength) {
      this.ensureRange(pos, endPos);
    }
    this.pos = endPos;
    return this._getStoredRange(pos, endPos);
  }

  getByteRange(begin, end) {
    if (begin < 0) {
      begin = 0;
    }
    if (end > this.end) {
      end = this.end;
    }
    if (end > this.progressiveDataLength) {
      this.ensureRange(begin, end);
    }
    return this._getStoredRange(begin, end);
  }

  discardChunksBefore(position) {
    const firstChunk = Math.max(0, Math.floor(position / this.chunkSize));
    this.#discardChunks(chunk => chunk < firstChunk);
  }

  /**
   * Releases every chunk outside the progressive prefix and the given byte
   * ranges. Callers must ensure that no reader still relies on chunk data
   * loaded before this call; later reads fetch the released chunks again
   * through `MissingDataException`.
   * @param {Array<{begin: number, end: number}>} retainedRanges
   * @returns {number} The number of released bytes.
   */
  discardChunksExcept(retainedRanges) {
    const retainedChunks = new Set();
    for (const { begin, end } of retainedRanges) {
      const endChunk = Math.min(
        Math.floor((Math.min(end, this.end) - 1) / this.chunkSize),
        this.numChunks - 1
      );
      for (
        let chunk = Math.max(0, Math.floor(begin / this.chunkSize));
        chunk <= endChunk;
        chunk++
      ) {
        retainedChunks.add(chunk);
      }
    }
    return this.#discardChunks(chunk => !retainedChunks.has(chunk));
  }

  #discardChunks(shouldDiscard) {
    // `ensureByte` and `ensureRange` trust every byte below
    // `progressiveDataLength`, hence its chunks always stay.
    const progressiveChunkCount = Math.ceil(
      this.progressiveDataLength / this.chunkSize
    );
    let releasedBytes = 0;
    for (const [chunk, bytes] of this._storedChunks) {
      if (chunk >= progressiveChunkCount && shouldDiscard(chunk)) {
        this._storedChunks.delete(chunk);
        this._loadedChunks.delete(chunk);
        releasedBytes += bytes.byteLength;
      }
    }
    return releasedBytes;
  }

  makeSubStream(start, length, dict = null) {
    if (length) {
      if (start + length > this.progressiveDataLength) {
        this.ensureRange(start, start + length);
      }
    } else if (start >= this.progressiveDataLength) {
      // When the `length` is undefined you do *not*, under any circumstances,
      // want to fallback on calling `this.ensureRange(start, this.end)` since
      // that would force the *entire* PDF file to be loaded, thus completely
      // breaking the whole purpose of using streaming and/or range requests.
      //
      // However, not doing any checking here could very easily lead to wasted
      // time/resources during e.g. parsing, since `MissingDataException`s will
      // require data to be re-parsed, which we attempt to minimize by at least
      // checking that the *beginning* of the data is available here.
      this.ensureByte(start);
    }

    function ChunkedStreamSubstream() {}
    ChunkedStreamSubstream.prototype = Object.create(this);
    ChunkedStreamSubstream.prototype.getMissingChunks = function () {
      const chunkSize = this.chunkSize;
      const beginChunk = Math.floor(this.start / chunkSize);
      const endChunk = Math.floor((this.end - 1) / chunkSize) + 1;
      const missingChunks = [];
      for (let chunk = beginChunk; chunk < endChunk; ++chunk) {
        if (!this._loadedChunks.has(chunk)) {
          missingChunks.push(chunk);
        }
      }
      return missingChunks;
    };
    Object.defineProperty(ChunkedStreamSubstream.prototype, "isDataLoaded", {
      get() {
        return (
          this.numChunksLoaded === this.numChunks ||
          this.getMissingChunks().length === 0
        );
      },
      configurable: true,
    });

    const subStream = new ChunkedStreamSubstream();
    subStream.pos = subStream.start = start;
    subStream.end = start + length || this.end;
    subStream.dict = dict;
    return subStream;
  }

  clone() {
    function ChunkedStreamClone() {}

    ChunkedStreamClone.prototype = Object.create(this);
    const clone = new ChunkedStreamClone();
    clone.pos = clone.start = this.start;
    clone.end = this.end;
    clone.dict = this.dict?.clone?.() ?? this.dict;
    return clone;
  }

  getBaseStreams() {
    return [this];
  }
}

class ChunkedStreamManager {
  #abortReason = null;

  currRequestId = 0;

  _chunksNeededByRequest = new Map();

  #loadedStreamCapability = Promise.withResolvers();

  _promisesByRequest = new Map();

  _requestsByChunk = new Map();

  constructor(pdfStream, args) {
    this.length = args.length;
    this.chunkSize = args.rangeChunkSize;
    this.stream = new ChunkedStream(this.length, this.chunkSize, this);
    this.pdfStream = pdfStream;
    this.disableAutoFetch = args.disableAutoFetch;
    this.msgHandler = args.msgHandler;
  }

  async sendRequest(begin, end) {
    const rangeReader = this.pdfStream.getRangeReader(begin, end);
    let nextBegin = begin;
    let receivedBytes = 0;
    let chunks = [];
    let chunksLength = 0;

    const flush = () => {
      if (chunksLength === 0) {
        return;
      }
      const data = arrayBuffersToBytes(chunks);
      chunks = [];
      chunksLength = 0;
      this.onReceiveData({
        chunk: data.buffer,
        begin: nextBegin,
      });
      nextBegin += data.byteLength;
      receivedBytes += data.byteLength;
    };

    while (true) {
      const { value, done } = await rangeReader.read();

      if (this.#abortReason) {
        chunks = null;
        return; // Ignoring any data after abort.
      }
      if (done) {
        break;
      }
      if (typeof PDFJSDev === "undefined" || PDFJSDev.test("TESTING")) {
        assert(
          value instanceof ArrayBuffer,
          "sendRequest - expected an ArrayBuffer."
        );
      }
      if (value.byteLength === 0) {
        continue;
      }
      const nextEnd = nextBegin + chunksLength + value.byteLength;
      if (nextEnd > this.length) {
        throw new Error(
          `Range reader returned data beyond the stream end: ${nextEnd} > ${this.length}`
        );
      }

      let valueOffset = 0;
      while (valueOffset < value.byteLength) {
        const bytesToChunkBoundary =
          this.chunkSize - ((nextBegin + chunksLength) % this.chunkSize);
        const length = Math.min(
          value.byteLength - valueOffset,
          bytesToChunkBoundary
        );
        chunks.push(
          valueOffset === 0 && length === value.byteLength
            ? value
            : value.slice(valueOffset, valueOffset + length)
        );
        chunksLength += length;
        valueOffset += length;

        if (
          chunksLength === this.chunkSize ||
          nextBegin + chunksLength === this.length
        ) {
          flush();
        }
      }
    }

    if (receivedBytes === 0 && this.disableAutoFetch) {
      // The range request wasn't dispatched, see the "GetRangeReader" handler
      // in the `src/display/api.js` file.
      return;
    }
    if (chunksLength > 0) {
      throw new Error(
        `Range reader ended with an incomplete chunk at ${nextBegin + chunksLength}`
      );
    }
    if (nextBegin < end) {
      throw new Error(
        `Range reader ended before the requested end: ${nextBegin} < ${end}`
      );
    }
  }

  /**
   * Get all the chunks that are not yet loaded and group them into
   * contiguous ranges to load in as few requests as possible.
   */
  requestAllChunks(noFetch = false) {
    if (!noFetch && !this.#abortReason) {
      const missingChunks = this.stream.getMissingChunks();
      this.#requestChunks(missingChunks);
    }
    return this.#loadedStreamCapability.promise;
  }

  #requestChunks(chunks) {
    if (this.#abortReason) {
      return Promise.reject(this.#abortReason);
    }
    const requestId = this.currRequestId++;

    const chunksNeeded = new Set();
    this._chunksNeededByRequest.set(requestId, chunksNeeded);
    for (const chunk of chunks) {
      if (!this.stream.hasChunk(chunk)) {
        chunksNeeded.add(chunk);
      }
    }

    if (chunksNeeded.size === 0) {
      return Promise.resolve();
    }

    const capability = Promise.withResolvers();
    this._promisesByRequest.set(requestId, capability);

    const chunksToRequest = [];
    for (const chunk of chunksNeeded) {
      const requestIds = this._requestsByChunk.getOrInsertComputed(
        chunk,
        () => {
          chunksToRequest.push(chunk);
          return [];
        }
      );
      requestIds.push(requestId);
    }

    if (chunksToRequest.length > 0) {
      const groupedChunksToRequest = this.groupChunks(chunksToRequest);
      for (const groupedChunk of groupedChunksToRequest) {
        const begin = groupedChunk.beginChunk * this.chunkSize;
        const end = Math.min(
          groupedChunk.endChunk * this.chunkSize,
          this.length
        );
        this.sendRequest(begin, end).catch(capability.reject);
      }
    }

    // Prevent "uncaught exception: Object"-messages in the console.
    capability.promise.catch(() => {});

    return capability.promise;
  }

  getStream() {
    return this.stream;
  }

  /**
   * Loads any chunks in the requested range that are not yet loaded.
   */
  requestRange(begin, end) {
    end = Math.min(end, this.length);

    const beginChunk = this.getBeginChunk(begin);
    const endChunk = this.getEndChunk(end);

    const chunks = [];
    for (let chunk = beginChunk; chunk < endChunk; ++chunk) {
      chunks.push(chunk);
    }
    return this.#requestChunks(chunks);
  }

  requestRanges(ranges = []) {
    const chunksToRequest = [];
    for (const range of ranges) {
      const beginChunk = this.getBeginChunk(range.begin);
      const endChunk = this.getEndChunk(range.end);
      for (let chunk = beginChunk; chunk < endChunk; ++chunk) {
        if (!chunksToRequest.includes(chunk)) {
          chunksToRequest.push(chunk);
        }
      }
    }

    chunksToRequest.sort((a, b) => a - b);
    return this.#requestChunks(chunksToRequest);
  }

  /**
   * Groups a sorted array of chunks into as few contiguous larger
   * chunks as possible.
   */
  groupChunks(chunks) {
    const groupedChunks = [];
    const maxChunksPerRequest = Math.max(
      1,
      Math.floor((8 * 1024 * 1024) / this.chunkSize)
    );
    let beginChunk = -1;
    let prevChunk = -1;

    for (let i = 0, ii = chunks.length; i < ii; ++i) {
      const chunk = chunks[i];
      if (beginChunk < 0) {
        beginChunk = chunk;
      }

      if (
        prevChunk >= 0 &&
        (prevChunk + 1 !== chunk || chunk - beginChunk >= maxChunksPerRequest)
      ) {
        groupedChunks.push({ beginChunk, endChunk: prevChunk + 1 });
        beginChunk = chunk;
      }
      if (i + 1 === chunks.length) {
        groupedChunks.push({ beginChunk, endChunk: chunk + 1 });
      }

      prevChunk = chunk;
    }
    return groupedChunks;
  }

  onReceiveData(args) {
    const { chunkSize, length, stream } = this;

    const chunk = args.chunk;
    const isProgressive = args.begin === undefined;
    const begin = isProgressive ? stream.progressiveDataLength : args.begin;
    const end = begin + chunk.byteLength;

    const beginChunk = Math.floor(begin / chunkSize);
    const endChunk =
      end < length ? Math.floor(end / chunkSize) : Math.ceil(end / chunkSize);

    if (isProgressive) {
      stream.onReceiveProgressiveData(chunk);
    } else {
      stream.onReceiveData(begin, chunk);
    }

    if (stream.isDataLoaded) {
      this.#loadedStreamCapability.resolve(stream);
    }

    const loadedRequests = [];
    for (let curChunk = beginChunk; curChunk < endChunk; ++curChunk) {
      // The server might return more chunks than requested.
      const requestIds = this._requestsByChunk.get(curChunk);
      if (!requestIds) {
        continue;
      }
      this._requestsByChunk.delete(curChunk);

      for (const requestId of requestIds) {
        const chunksNeeded = this._chunksNeededByRequest.get(requestId);
        if (chunksNeeded.has(curChunk)) {
          chunksNeeded.delete(curChunk);
        }

        if (chunksNeeded.size > 0) {
          continue;
        }
        loadedRequests.push(requestId);
      }
    }

    // If there are no pending requests, automatically fetch the next
    // unfetched chunk of the PDF file.
    if (
      !this.disableAutoFetch &&
      !this._requestsByChunk.size &&
      !this.#abortReason
    ) {
      let nextEmptyChunk;
      if (stream.numChunksLoaded === 1) {
        // This is a special optimization so that after fetching the first
        // chunk, rather than fetching the second chunk, we fetch the last
        // chunk.
        const lastChunk = stream.numChunks - 1;
        if (!stream.hasChunk(lastChunk)) {
          nextEmptyChunk = lastChunk;
        }
      } else {
        nextEmptyChunk = stream.nextEmptyChunk(endChunk);
      }
      if (Number.isInteger(nextEmptyChunk)) {
        this.#requestChunks([nextEmptyChunk]);
      }
    }

    for (const requestId of loadedRequests) {
      const capability = this._promisesByRequest.get(requestId);
      this._promisesByRequest.delete(requestId);
      capability.resolve();
    }

    this.msgHandler.send("DocProgress", {
      loaded: MathClamp(
        stream.numChunksLoaded * chunkSize,
        stream.progressiveDataLength,
        length
      ),
      total: length,
    });
  }

  /**
   * Releases idle chunk data outside the progressive prefix and the given
   * byte ranges. Auto-fetching documents keep their data, and no chunk is
   * released while a range request is pending, so every request resolves
   * with all of its chunks loaded.
   * @param {Array<{begin: number, end: number}>} retainedRanges
   * @returns {number} The number of released bytes.
   */
  discardIdleChunks(retainedRanges) {
    if (
      !this.disableAutoFetch ||
      this.#abortReason ||
      this._requestsByChunk.size > 0
    ) {
      return 0;
    }
    return this.stream.discardChunksExcept(retainedRanges);
  }

  getBeginChunk(begin) {
    return Math.floor(begin / this.chunkSize);
  }

  getEndChunk(end) {
    return Math.floor((end - 1) / this.chunkSize) + 1;
  }

  abort(reason) {
    assert(reason instanceof Error, "abort must have a valid reason");
    this.#abortReason = reason;
    this.pdfStream?.cancelAllRequests(reason);

    for (const capability of this._promisesByRequest.values()) {
      capability.reject(reason);
    }
    this.#loadedStreamCapability.reject(reason);
  }
}

export { ChunkedStream, ChunkedStreamManager };
