/* Copyright 2017 Mozilla Foundation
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

import {
  AbortException,
  FormatError,
  isNodeJS,
} from "../../src/shared/util.js";
import {
  ChunkedStream,
  ChunkedStreamManager,
} from "../../src/core/chunked_stream.js";
import { Dict, Ref } from "../../src/core/primitives.js";
import { createImage } from "../../src/core/editor/pdf_images.js";
import { FlateStream } from "../../src/core/flate_stream.js";
import { MissingDataException } from "../../src/core/core_utils.js";
import { NetworkPdfManager } from "../../src/core/pdf_manager.js";
import { ObjectLoader } from "../../src/core/object_loader.js";
import { PDFDataRangeTransport } from "../../src/display/api.js";
import { PDFDataTransportStream } from "../../src/display/transport_stream.js";
import { PredictorStream } from "../../src/core/predictor_stream.js";
import { Stream } from "../../src/core/stream.js";
import { XRef } from "../../src/core/xref.js";

function concatUint8Arrays(...arrays) {
  const result = new Uint8Array(
    arrays.reduce((length, array) => length + array.length, 0)
  );
  let offset = 0;
  for (const array of arrays) {
    result.set(array, offset);
    offset += array.length;
  }
  return result;
}

function toArrayBuffer(bytes) {
  return bytes.buffer.slice(
    bytes.byteOffset,
    bytes.byteOffset + bytes.byteLength
  );
}

function buildCrossReferenceStreamPdf({ splitXRefDictionary = false } = {}) {
  const encode = value => new TextEncoder().encode(value);
  const object2 = "<< /Type /Catalog /Pages 3 0 R >>";
  const object3 = "<< /Type /Pages /Kids [] /Count 0 >>";
  const objectHeader = `2 0 3 ${object2.length + 1}\n`;
  const objectData = encode(`${objectHeader}${object2}\n${object3}\n`);
  const object1Header = encode(
    `1 0 obj\n<< /Type /ObjStm /N 2 /First ${objectHeader.length} /Length ${objectData.length} >>\nstream\n`
  );
  const object1 = concatUint8Arrays(
    object1Header,
    objectData,
    encode("endstream\nendobj\n")
  );
  const prefix = encode("%PDF-1.5\n");
  const object1Offset = prefix.length;
  const object4Offset = object1Offset + object1.length;
  const object4Trailer = encode("\nendstream\nendobj\n");
  const scanWindowBytes = 1024 * 1024;
  const headerDistance = 100;
  let fillerLength = 2 * 1024 * 1024;

  if (splitXRefDictionary) {
    const maxFillerAdjustments = 100;
    let converged = false;
    for (let iteration = 0; iteration < maxFillerAdjustments; iteration++) {
      const object4HeaderLength = encode(
        `4 0 obj\n<< /Length ${fillerLength} >>\nstream\n`
      ).length;
      const object5Offset =
        object4Offset +
        object4HeaderLength +
        fillerLength +
        object4Trailer.length;
      const boundary =
        Math.ceil((object5Offset + headerDistance) / scanWindowBytes) *
        scanWindowBytes;
      const nextFillerLength =
        boundary -
        headerDistance -
        object4Offset -
        object4HeaderLength -
        object4Trailer.length;
      if (nextFillerLength === fillerLength) {
        converged = true;
        break;
      }
      fillerLength = nextFillerLength;
    }
    if (!converged) {
      throw new Error("The XRef dictionary filler length did not converge.");
    }
  }

  const filler = new Uint8Array(fillerLength).fill(0x41);
  const object4Header = encode(
    `4 0 obj\n<< /Length ${filler.length} >>\nstream\n`
  );
  const object4 = concatUint8Arrays(object4Header, filler, object4Trailer);
  const object5Offset = object4Offset + object4.length;
  const entries = [
    [0, 0, 65535],
    [1, object1Offset, 0],
    [2, 1, 0],
    [2, 1, 1],
    [1, object4Offset, 0],
    [1, object5Offset, 0],
  ];
  const xrefData = new Uint8Array(entries.length * 7);
  const view = new DataView(xrefData.buffer);
  for (let i = 0; i < entries.length; i++) {
    const [type, value, generation] = entries[i];
    const offset = i * 7;
    xrefData[offset] = type;
    view.setUint32(offset + 1, value);
    view.setUint16(offset + 5, generation);
  }
  const xrefDictionaryPadding = splitXRefDictionary ? " ".repeat(128) : "";
  if (splitXRefDictionary) {
    const xrefMarkerOffset =
      object5Offset +
      encode("5 0 obj\n<< ").length +
      xrefDictionaryPadding.length;
    const boundary =
      Math.ceil(object5Offset / scanWindowBytes) * scanWindowBytes;
    if (
      object5Offset !== boundary - headerDistance ||
      xrefMarkerOffset <= boundary
    ) {
      throw new Error(
        "The XRef dictionary was not split across a scan window."
      );
    }
  }
  const xrefHeader = encode(
    `5 0 obj\n<< ${xrefDictionaryPadding}/Type /XRef /W [1 4 2] /Size ${entries.length} /Root 2 0 R /Length ${xrefData.length} >>\nstream\n`
  );
  const xref = concatUint8Arrays(
    xrefHeader,
    xrefData,
    encode(`\nendstream\nendobj\nstartxref\n${object5Offset}\n%%EOF\n`)
  );
  const trailingFiller = new Uint8Array(2 * 1024 * 1024).fill(0x42);
  return concatUint8Arrays(prefix, object1, object4, xref, trailingFiller);
}

function createNetworkPdfManager(data, requestedRanges) {
  const source = {
    getRangeReader(begin, end) {
      let done = false;
      return {
        read() {
          if (done) {
            return Promise.resolve({ value: undefined, done: true });
          }
          done = true;
          requestedRanges.push([begin, end]);
          const chunk = data.subarray(begin, end);
          return Promise.resolve({
            value: toArrayBuffer(chunk),
            done: false,
          });
        },
      };
    },
  };
  return new NetworkPdfManager({
    source,
    length: data.length,
    rangeChunkSize: 64 * 1024,
    disableAutoFetch: true,
    handler: { send() {} },
    docBaseUrl: null,
    docId: "chunked-xref-test",
    enableXfa: false,
    password: null,
    evaluatorOptions: {
      isOffscreenCanvasSupported: false,
      isImageDecoderSupported: false,
      canvasMaxAreaInBytes: -1,
    },
  });
}

function preloadNetworkPdf(manager, data) {
  const streamManager = manager.streamManager;
  const stream = streamManager.getStream();
  for (let begin = 0; begin < data.length; begin += stream.chunkSize) {
    const chunk = data.subarray(begin, begin + stream.chunkSize);
    streamManager.onReceiveData({
      begin,
      chunk: toArrayBuffer(chunk),
    });
  }
  return stream;
}

async function recoverCrossReferenceStream(data) {
  const requestedRanges = [];
  const manager = createNetworkPdfManager(data, requestedRanges);
  const stream = preloadNetworkPdf(manager, data);
  const xref = new XRef(stream, manager);
  const trailer = await manager.ensure(xref, "indexObjectsBounded", []);
  return { requestedRanges, stream, xref, trailer };
}

describe("stream", function () {
  describe("PredictorStream", function () {
    it("should decode simple predictor data", function () {
      const dict = new Dict();
      dict.set("Predictor", 12);
      dict.set("Colors", 1);
      dict.set("BitsPerComponent", 8);
      dict.set("Columns", 2);

      const input = new Stream(
        new Uint8Array([2, 100, 3, 2, 1, 255, 2, 1, 255]),
        0,
        9,
        dict
      );
      const predictor = new PredictorStream(input, /* length = */ 9, dict);
      const result = predictor.getBytes(6);

      expect(result).toEqual(new Uint8Array([100, 3, 101, 2, 102, 1]));
    });

    it("should decode the FlateDecode stream produced by createImage", async function () {
      if (isNodeJS) {
        pending("OffscreenCanvas is not supported in Node.js.");
      }
      const width = 2;
      const height = 2;
      const canvas = new OffscreenCanvas(width, height);
      const ctx = canvas.getContext("2d");
      const source = new Uint8ClampedArray([
        255, 0, 0, 255, 0, 255, 0, 255, 0, 0, 255, 255, 255, 255, 0, 255,
      ]);
      ctx.putImageData(new ImageData(source, width, height), 0, 0);
      const bitmap = canvas.transferToImageBitmap();
      const { imageStream } = await createImage(bitmap, /* xref = */ null, {
        closeBitmap: true,
      });

      expect(imageStream.dict.get("Filter").name).toEqual("FlateDecode");
      const flate = new FlateStream(imageStream, imageStream.length);
      const predictor = new PredictorStream(
        flate,
        imageStream.length,
        imageStream.dict.get("DecodeParms")
      );
      const decoded = predictor.getBytes(width * height * 3);
      const expected = new Uint8Array(width * height * 3);
      for (let i = 0, j = 0; i < source.length; i += 4, j += 3) {
        expected[j] = source[i];
        expected[j + 1] = source[i + 1];
        expected[j + 2] = source[i + 2];
      }
      expect(decoded).toEqual(expected);
    });
  });

  describe("PDFDataTransportStream", function () {
    it("should keep pending range reads until the final chunk", async function () {
      const transport = new PDFDataRangeTransport(2, null);
      transport.requestDataRange = () => {};
      const stream = new PDFDataTransportStream({
        pdfDataRangeTransport: transport,
      });
      const rangeReader = stream.getRangeReader(0, 2);
      let doneCalled = false;
      const onDone = rangeReader.onDone;
      rangeReader.onDone = () => {
        doneCalled = true;
        onDone?.();
      };

      const firstRead = rangeReader.read();
      let secondReadResolved = false;
      const secondRead = rangeReader.read().then(result => {
        secondReadResolved = true;
        return result;
      });

      transport.onDataRange(0, new Uint8Array([1]), /* isLast = */ false);
      expect(await firstRead).toEqual({
        value: new Uint8Array([1]).buffer,
        done: false,
      });
      await Promise.resolve();
      expect(secondReadResolved).toEqual(false);
      expect(doneCalled).toEqual(false);

      transport.onDataRange(0, new Uint8Array([2]), /* isLast = */ true);
      expect(await secondRead).toEqual({
        value: new Uint8Array([2]).buffer,
        done: false,
      });
      expect(doneCalled).toEqual(true);
      expect(await rangeReader.read()).toEqual({
        value: undefined,
        done: true,
      });
    });
  });

  describe("ChunkedStream", function () {
    it("should load and read sparse ranges", function () {
      const stream = new ChunkedStream(10, 4, null);
      expect(stream.bytes.byteLength).toEqual(0);

      stream.onReceiveData(0, new Uint8Array([0, 1, 2, 3]).buffer);
      stream.onReceiveData(4, new Uint8Array([4, 5, 6, 7]).buffer);
      stream.onReceiveData(8, new Uint8Array([8, 9]).buffer);

      expect(stream.getByteRange(2, 9)).toEqual(
        new Uint8Array([2, 3, 4, 5, 6, 7, 8])
      );
      expect(stream.bytes.byteLength).toEqual(0);
    });

    it("should discard old chunks and preserve cloned ranges", function () {
      const stream = new ChunkedStream(10, 4, null);
      stream.onReceiveData(0, new Uint8Array([0, 1, 2, 3]).buffer);
      stream.onReceiveData(4, new Uint8Array([4, 5, 6, 7]).buffer);
      stream.onReceiveData(8, new Uint8Array([8, 9]).buffer);

      stream.discardChunksBefore(8);

      expect(stream.getMissingChunks()).toEqual([0, 1]);
      expect(stream.clone().getByteRange(8, 10)).toEqual(
        new Uint8Array([8, 9])
      );
    });

    it("should not retain a progressive buffer spanning multiple chunks", function () {
      const stream = new ChunkedStream(8, 4, null);
      const data = new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7]);
      stream.onReceiveProgressiveData(data.buffer);
      data.fill(9);

      expect(stream.getByteRange(0, data.length)).toEqual(
        new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7])
      );
    });

    it("should reject a discarded chunk cached by a stream clone", function () {
      const stream = new ChunkedStream(12, 4, null);
      stream.onReceiveData(4, new Uint8Array([4, 5, 6, 7]).buffer);
      stream.onReceiveData(8, new Uint8Array([8, 9, 10, 11]).buffer);

      const clone = stream.clone();
      clone.ensureByte(4);
      stream.discardChunksBefore(8);

      expect(() => clone.ensureByte(4)).toThrowError(MissingDataException);
    });

    it("should keep the progressive prefix and retained ranges when discarding idle chunks", function () {
      const stream = new ChunkedStream(24, 4, null);
      stream.onReceiveProgressiveData(
        new Uint8Array([0, 1, 2, 3, 4, 5]).buffer
      );
      for (const begin of [8, 12, 16, 20]) {
        stream.onReceiveData(begin, new Uint8Array(4).fill(begin).buffer);
      }

      expect(stream.discardChunksExcept([{ begin: 17, end: 23 }])).toEqual(8);

      // The partially received progressive chunk stays stored, but unloaded.
      expect(stream.getMissingChunks()).toEqual([1, 2, 3]);
      expect(stream.getByteRange(0, 6)).toEqual(
        new Uint8Array([0, 1, 2, 3, 4, 5])
      );
      expect(stream.getByteRange(16, 24)).toEqual(
        new Uint8Array([16, 16, 16, 16, 20, 20, 20, 20])
      );
      expect(() => stream.getByteRange(8, 12)).toThrowError(
        MissingDataException
      );
      expect(() => stream.makeSubStream(12, 4).getBytes()).toThrowError(
        MissingDataException
      );

      stream.onReceiveData(8, new Uint8Array(4).fill(8).buffer);
      expect(stream.getByteRange(8, 12)).toEqual(new Uint8Array(4).fill(8));
      expect(stream.getMissingChunks()).toEqual([1, 3]);
    });

    it("should recover compressed objects after bounded xref recovery", async function () {
      const data = buildCrossReferenceStreamPdf();
      const { requestedRanges, stream, xref, trailer } =
        await recoverCrossReferenceStream(data);

      expect(trailer.getRaw("Root")).toEqual(Ref.get(2, 0));
      expect(xref.getEntry(2)).toEqual(
        jasmine.objectContaining({ offset: 1, gen: 0 })
      );
      expect(stream._storedChunks.size).toBeLessThan(stream.numChunks);
      expect(stream._storedChunks.has(0)).toBeFalse();

      const root = await xref.fetchAsync(Ref.get(2, 0));

      expect(root.get("Type").name).toEqual("Catalog");
      expect(root.get("Pages").get("Count")).toEqual(0);
      expect(requestedRanges.length).toBeGreaterThanOrEqual(2);
      expect(requestedRanges.some(([begin]) => begin === 0)).toBeTrue();
      expect(
        requestedRanges.some(([begin]) => begin >= stream.chunkSize)
      ).toBeTrue();
      expect(stream._storedChunks.size).toBeLessThan(stream.numChunks);
    });

    it("should recover an XRef stream split across scan windows", async function () {
      const data = buildCrossReferenceStreamPdf({
        splitXRefDictionary: true,
      });
      const { requestedRanges, stream, xref, trailer } =
        await recoverCrossReferenceStream(data);

      expect(trailer.getRaw("Root")).toEqual(Ref.get(2, 0));
      expect(xref.getEntry(2)).toEqual(
        jasmine.objectContaining({ offset: 1, gen: 0 })
      );
      expect(stream._storedChunks.size).toBeLessThan(stream.numChunks);
      expect(stream._storedChunks.has(0)).toBeFalse();

      const root = await xref.fetchAsync(Ref.get(2, 0));

      expect(root.get("Type").name).toEqual("Catalog");
      expect(root.get("Pages").get("Count")).toEqual(0);
      expect(requestedRanges.length).toBeGreaterThanOrEqual(2);
      expect(requestedRanges.some(([begin]) => begin === 0)).toBeTrue();
      expect(
        requestedRanges.some(([begin]) => begin >= stream.chunkSize)
      ).toBeTrue();
      expect(stream._storedChunks.size).toBeLessThan(stream.numChunks);
    });

    it("should preserve an existing object with a newer generation", async function () {
      const firstObjectOffset = "%PDF-1.4\n".length;
      const data = new TextEncoder().encode(
        "%PDF-1.4\n" +
          "2 1 obj\n" +
          "<< /Type /Catalog /Pages << /Count 0 >> >>\n" +
          "endobj\n" +
          "2 0 obj\n" +
          "<< /Invalid\n" +
          "trailer\n" +
          "<< /Root << /Type /Catalog /Pages << /Count 0 >> >> >>\n" +
          "2 1 obj\n" +
          "<< /Broken\n"
      );
      const manager = new NetworkPdfManager({
        source: {
          getRangeReader(begin, end) {
            let done = false;
            return {
              read: () => {
                if (done) {
                  return Promise.resolve({ value: undefined, done: true });
                }
                done = true;
                return Promise.resolve({
                  value: toArrayBuffer(data.subarray(begin, end)),
                  done: false,
                });
              },
            };
          },
        },
        length: data.length,
        rangeChunkSize: data.length,
        disableAutoFetch: true,
        handler: { send() {} },
        docBaseUrl: null,
        docId: "duplicate-object-test",
        enableXfa: false,
        password: null,
        evaluatorOptions: {
          isOffscreenCanvasSupported: false,
          isImageDecoderSupported: false,
          canvasMaxAreaInBytes: -1,
        },
      });
      const stream = preloadNetworkPdf(manager, data);
      const xref = new XRef(stream, manager);

      await manager.ensure(xref, "indexObjectsBounded", []);

      expect(xref.getEntry(2)).toEqual(
        jasmine.objectContaining({
          offset: firstObjectOffset,
          gen: 1,
          uncompressed: true,
        })
      );
    });

    it("should decode >2 GiB, >4 GiB, and >10 GiB XRef stream offsets", function () {
      const encodeBigEndian = (value, width) => {
        const bytes = new Uint8Array(width);
        let remaining = BigInt(value);
        for (let i = width - 1; i >= 0; i--) {
          bytes[i] = Number(remaining & 0xffn);
          remaining >>= 8n;
        }
        return bytes;
      };

      const cases = [
        {
          offsetFieldWidth: 4,
          offsets: [0, 0x8000_0040, 0xffff_fffe],
        },
        {
          offsetFieldWidth: 5,
          offsets: [0, 0x01_0000_0040, 5_000_000_123],
        },
        {
          offsetFieldWidth: 8,
          offsets: [
            0,
            10_000_000_586,
            12 * 1024 ** 3 + 1234,
            Number.MAX_SAFE_INTEGER,
          ],
        },
      ];

      for (const { offsetFieldWidth, offsets } of cases) {
        const rowWidth = 1 + offsetFieldWidth + 2;
        const data = new Uint8Array(offsets.length * rowWidth);
        for (let i = 0; i < offsets.length; i++) {
          const rowStart = i * rowWidth;
          data[rowStart] = i === 0 ? 0 : 1;
          data.set(encodeBigEndian(offsets[i], offsetFieldWidth), rowStart + 1);
          data.set(
            encodeBigEndian(i === 0 ? 65535 : 0, 2),
            rowStart + 1 + offsetFieldWidth
          );
        }
        const dict = new Dict();
        dict.set("W", [1, offsetFieldWidth, 2]);
        dict.set("Size", offsets.length);
        const stream = new Stream(data, 0, data.length, dict);
        const xref = new XRef(stream, null);

        xref.processXRefStream(stream);

        expect(xref.getEntry(0)).toBeNull();
        for (let i = 1; i < offsets.length; i++) {
          expect(xref.getEntry(i)).toEqual(
            jasmine.objectContaining({
              offset: offsets[i],
              gen: 0,
              uncompressed: true,
            })
          );
        }
      }
    });

    it("should reject XRef stream offsets exceeding Number.MAX_SAFE_INTEGER", function () {
      const data = new Uint8Array([
        1, 0x00, 0x20, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      ]);
      const dict = new Dict();
      dict.set("W", [1, 8, 2]);
      dict.set("Size", 1);
      const stream = new Stream(data, 0, data.length, dict);
      const xref = new XRef(stream, null);

      expect(() => xref.processXRefStream(stream)).toThrowError(
        FormatError,
        /Invalid XRef entry offset/
      );
    });
  });

  describe("ObjectLoader", function () {
    async function loadWithUnreadableObject(length) {
      const fetched = [];
      let requestedAllChunks = false;
      const xref = {
        stream: {
          isDataLoaded: false,
          manager: {
            length,
            requestAllChunks() {
              requestedAllChunks = true;
              return Promise.resolve();
            },
            requestRanges: () => Promise.resolve(),
          },
        },
        fetch(ref) {
          fetched.push(ref.toString());
          if (ref.num === 1) {
            throw new FormatError("Unreadable object.");
          }
          return new Dict();
        },
      };
      const dict = new Dict();
      dict.set("A", Ref.get(1, 0));
      dict.set("B", Ref.get(2, 0));
      // The walk visits the keys in reverse order.
      await ObjectLoader.load(dict, ["B", "A"], xref);
      return { fetched, requestedAllChunks };
    }

    it("should load all data of a small file after an unreadable object", async function () {
      expect(await loadWithUnreadableObject(32 * 1024 * 1024)).toEqual({
        fetched: ["1R"],
        requestedAllChunks: true,
      });
    });

    it("should skip an unreadable object of a large file", async function () {
      expect(await loadWithUnreadableObject(32 * 1024 * 1024 + 1)).toEqual({
        fetched: ["1R", "2R"],
        requestedAllChunks: false,
      });
    });
  });

  describe("ChunkedStreamManager", function () {
    it("rejects pending and subsequent range requests with the abort reason", async function () {
      const manager = new ChunkedStreamManager(
        {
          getRangeReader: () => ({ read: () => new Promise(() => {}) }),
          cancelAllRequests() {},
        },
        {
          length: 1024,
          rangeChunkSize: 64,
          disableAutoFetch: true,
          msgHandler: null,
        }
      );
      manager.requestAllChunks(true).catch(() => {});
      const pending = manager.requestRange(128, 192);
      const reason = new AbortException("Worker was terminated.");
      manager.abort(reason);
      await expectAsync(pending).toBeRejectedWith(reason);
      await expectAsync(manager.requestRange(192, 256)).toBeRejectedWith(
        reason
      );
      await expectAsync(
        manager.requestRanges([{ begin: 256, end: 320 }])
      ).toBeRejectedWith(reason);
    });

    it("should align streamed range-reader chunks before storing them", async function () {
      const data = new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
      const manager = new ChunkedStreamManager(
        {
          getRangeReader(begin, end) {
            let offset = begin;
            return {
              read() {
                if (offset >= end) {
                  return Promise.resolve({ value: undefined, done: true });
                }
                const nextOffset = Math.min(offset + 3, end);
                const chunk = toArrayBuffer(data.subarray(offset, nextOffset));
                offset = nextOffset;
                return Promise.resolve({ value: chunk, done: false });
              },
            };
          },
        },
        {
          length: data.length,
          rangeChunkSize: 4,
          disableAutoFetch: true,
          msgHandler: { send() {} },
        }
      );

      await manager.requestRange(0, data.length);

      expect(manager.stream.getByteRange(0, data.length)).toEqual(data);
    });

    it("should retain complete chunks returned beyond the requested range", async function () {
      const data = new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
      const manager = new ChunkedStreamManager(
        {
          getRangeReader(begin) {
            let done = false;
            return {
              read() {
                if (done) {
                  return Promise.resolve({ value: undefined, done: true });
                }
                done = true;
                return Promise.resolve({
                  value: toArrayBuffer(data.subarray(begin)),
                  done: false,
                });
              },
            };
          },
        },
        {
          length: data.length,
          rangeChunkSize: 4,
          disableAutoFetch: true,
          msgHandler: { send() {} },
        }
      );

      await manager.requestRange(0, 8);

      expect(manager.stream.getByteRange(0, data.length)).toEqual(data);
    });

    it("should only discard idle chunks without pending range requests", async function () {
      const data = Uint8Array.from({ length: 16 }, (_, i) => i);
      let releaseRead = null;
      const manager = new ChunkedStreamManager(
        {
          getRangeReader(begin, end) {
            let done = false;
            return {
              async read() {
                if (done) {
                  return { value: undefined, done: true };
                }
                done = true;
                if (begin === 12) {
                  await new Promise(resolve => {
                    releaseRead = resolve;
                  });
                }
                return {
                  value: toArrayBuffer(data.subarray(begin, end)),
                  done: false,
                };
              },
            };
          },
        },
        {
          length: data.length,
          rangeChunkSize: 4,
          disableAutoFetch: true,
          msgHandler: { send() {} },
        }
      );
      await manager.requestRange(0, 8);
      const pending = manager.requestRange(12, 16);

      expect(manager.discardIdleChunks([])).toEqual(0);
      expect(manager.stream.getMissingChunks()).toEqual([2, 3]);

      releaseRead();
      await pending;
      // Like a parsed annotation appearance, this stream outlives the discard.
      const longLivedStream = manager.stream.makeSubStream(0, 8);
      expect(manager.discardIdleChunks([{ begin: 12, end: 16 }])).toEqual(8);
      expect(manager.stream.getMissingChunks()).toEqual([0, 1, 2]);
      expect(() => longLivedStream.getBytes()).toThrowError(
        MissingDataException
      );

      await ObjectLoader.loadStream(longLivedStream, {
        stream: manager.stream,
      });
      longLivedStream.reset();
      expect(longLivedStream.getBytes()).toEqual(data.subarray(0, 8));
    });

    it("should keep the chunks of auto-fetching documents", function () {
      const manager = new ChunkedStreamManager(
        {},
        {
          length: 8,
          rangeChunkSize: 4,
          disableAutoFetch: false,
          msgHandler: null,
        }
      );
      manager.stream.onReceiveData(4, new Uint8Array(4).buffer);

      expect(manager.discardIdleChunks([])).toEqual(0);
      expect(manager.stream.getMissingChunks()).toEqual([0]);
    });

    it("should cap grouped range requests at 8 MiB", function () {
      const manager = new ChunkedStreamManager(
        {},
        {
          length: 10 * 1024 * 1024,
          rangeChunkSize: 1024 * 1024,
          disableAutoFetch: false,
          msgHandler: null,
        }
      );

      expect(
        manager.groupChunks(Array.from({ length: 10 }, (_, i) => i))
      ).toEqual([
        { beginChunk: 0, endChunk: 8 },
        { beginChunk: 8, endChunk: 10 },
      ]);
    });
  });
});
