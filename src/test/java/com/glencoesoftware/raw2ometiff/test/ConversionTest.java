/**
 * Copyright (c) 2020 Glencoe Software, Inc. All rights reserved.
 *
 * This software is distributed under the terms described by the LICENSE.txt
 * file you can find at the root of the distribution bundle.  If the file is
 * missing please request a copy by contacting info@glencoesoftware.com
 */
package com.glencoesoftware.raw2ometiff.test;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Array;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.ShortBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.glencoesoftware.bioformats2raw.Converter;
import com.glencoesoftware.bioformats2raw.SupportedVersions;
import com.glencoesoftware.pyramid.CompressionType;
import com.glencoesoftware.pyramid.PyramidFromDirectoryWriter;

import dev.zarr.zarrjava.store.FilesystemStore;
import dev.zarr.zarrjava.v3.ArrayMetadata;
import dev.zarr.zarrjava.v3.chunkkeyencoding.DefaultChunkKeyEncoding;

import loci.common.DataTools;
import loci.common.services.ServiceFactory;
import loci.formats.FormatException;
import loci.formats.FormatTools;
import loci.formats.ImageReader;
import loci.formats.ome.OMEXMLMetadata;
import loci.formats.services.OMEXMLService;
import loci.formats.tiff.IFD;
import loci.formats.tiff.IFDList;
import loci.formats.tiff.TiffParser;
import picocli.CommandLine;
import picocli.CommandLine.ExecutionException;

import org.apache.commons.lang3.SystemUtils;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class ConversionTest {

  Path input;

  Path output;

  Path outputOmeTiff;

  Converter converter;

  PyramidFromDirectoryWriter writer;

  /**
   * Set up the temporary directory for conversion output.
   *
   * @param tmp temporary directory (automatically created)
   */
  @BeforeEach
  public void setup(@TempDir Path tmp) throws Exception {
    output = tmp.resolve("test");
  }

  static Stream<Arguments> getVersions() {
    return Stream.of(
      Arguments.of(SupportedVersions.NGFF_04),
      Arguments.of(SupportedVersions.NGFF_05),
      Arguments.of(SupportedVersions.NGFF_DEV)
    );
  }

  static Stream<Arguments> getCompressionTypeVersions() {
    return Stream.of(
      Arguments.of(SupportedVersions.NGFF_04, CompressionType.UNCOMPRESSED),
      Arguments.of(SupportedVersions.NGFF_04, CompressionType.LZW),
      Arguments.of(SupportedVersions.NGFF_04, CompressionType.ZLIB),
      Arguments.of(SupportedVersions.NGFF_04, CompressionType.JPEG),
      Arguments.of(SupportedVersions.NGFF_04, CompressionType.JPEG_2000),
      Arguments.of(SupportedVersions.NGFF_04, CompressionType.JPEG_2000_LOSSY),
      Arguments.of(SupportedVersions.NGFF_05, CompressionType.UNCOMPRESSED),
      Arguments.of(SupportedVersions.NGFF_05, CompressionType.LZW),
      Arguments.of(SupportedVersions.NGFF_05, CompressionType.ZLIB),
      Arguments.of(SupportedVersions.NGFF_05, CompressionType.JPEG),
      Arguments.of(SupportedVersions.NGFF_05, CompressionType.JPEG_2000),
      Arguments.of(SupportedVersions.NGFF_05, CompressionType.JPEG_2000_LOSSY)
    );
  }

  static Stream<Arguments> getPixelTypeVersions() {
    return Stream.of(
      Arguments.of(SupportedVersions.NGFF_04, "int8"),
      Arguments.of(SupportedVersions.NGFF_04, "uint8"),
      Arguments.of(SupportedVersions.NGFF_04, "int16"),
      Arguments.of(SupportedVersions.NGFF_04, "uint16"),
      Arguments.of(SupportedVersions.NGFF_04, "int32"),
      Arguments.of(SupportedVersions.NGFF_04, "uint32"),
      Arguments.of(SupportedVersions.NGFF_04, "float"),
      Arguments.of(SupportedVersions.NGFF_04, "double"),
      Arguments.of(SupportedVersions.NGFF_05, "int8"),
      Arguments.of(SupportedVersions.NGFF_05, "uint8"),
      Arguments.of(SupportedVersions.NGFF_05, "int16"),
      Arguments.of(SupportedVersions.NGFF_05, "uint16"),
      Arguments.of(SupportedVersions.NGFF_05, "int32"),
      Arguments.of(SupportedVersions.NGFF_05, "uint32"),
      Arguments.of(SupportedVersions.NGFF_05, "float"),
      Arguments.of(SupportedVersions.NGFF_05, "double")
    );
  }

  /**
   * Run the bioformats2raw main method and check for success or failure.
   *
   * @param additionalArgs CLI arguments as needed beyond "input output"
   */
  void assertBioFormats2Raw(String...additionalArgs) throws IOException {
    List<String> args = new ArrayList<String>();
    for (String arg : additionalArgs) {
      if (!arg.isEmpty()) {
        args.add(arg);
      }
    }
    args.add(input.toString());
    args.add(output.toString());
    try {
      converter = new Converter();
      CommandLine.call(converter, args.toArray(new String[]{}));
      if (args.contains(SupportedVersions.NGFF_05.toString()) ||
        args.contains(SupportedVersions.NGFF_DEV.toString()))
      {
        assertTrue(Files.exists(output.resolve("zarr.json")));
      }
      else {
        assertTrue(Files.exists(output.resolve(".zattrs")));
      }
      assertTrue(Files.exists(
        output.resolve("OME").resolve("METADATA.ome.xml")));
    }
    catch (RuntimeException rt) {
      throw rt;
    }
    catch (Throwable t) {
      throw new RuntimeException(t);
    }
  }

  /**
   * Run the PyramidFromDirectoryWriter main method and check for success or
   * failure.
   *
   * @param additionalArgs CLI arguments as needed beyond "input output"
   */
  void assertTool(String...additionalArgs) throws IOException {
    assertTool(0, 0, additionalArgs);
  }

  /**
   * Run the PyramidFromDirectoryWriter main method and check for success or
   * failure.
   *
   * @param seriesCount number of series to expect, if splitting
   * @param fileCount number of files to expect, if splitting
   * @param additionalArgs CLI arguments as needed beyond "input output"
   */
  void assertTool(int seriesCount, int fileCount, String...additionalArgs)
    throws IOException
  {
    List<String> args = new ArrayList<String>();
    for (String arg : additionalArgs) {
      args.add(arg);
    }
    args.add(output.toString());
    outputOmeTiff = output.resolve("output.ome.tiff");
    args.add(outputOmeTiff.toString());
    try {
      writer = new PyramidFromDirectoryWriter();
      CommandLine.call(writer, args.toArray(new String[]{}));
      if (fileCount == 0) {
        assertTrue(Files.exists(outputOmeTiff));
      }
      else if (seriesCount == fileCount) {
        String prefix = output.resolve("output").toString();
        for (int i=0; i<fileCount; i++) {
          assertTrue(Files.exists(
            Paths.get(prefix + "_s" + i + ".ome.tiff")));
        }
        assertFalse(Files.exists(
            Paths.get(prefix + "_s" +
            fileCount + ".ome.tiff")));
      }
      else {
        String prefix = output.resolve("output").toString();
        for (int i=0; i<seriesCount; i++) {
          assertTrue(Files.exists(
            Paths.get(prefix + "_s" + i + "_z0_c0_t0.ome.tiff")));
        }
        assertFalse(Files.exists(Paths.get(prefix + "_s0.ome.tiff")));
      }
    }
    catch (RuntimeException rt) {
      throw rt;
    }
    catch (Throwable t) {
      throw new RuntimeException(t);
    }
  }

  static Path fake(String...args) {
    assertTrue(args.length %2 == 0);
    Map<String, String> options = new HashMap<String, String>();
    for (int i = 0; i < args.length; i += 2) {
      options.put(args[i], args[i+1]);
    }
    return fake(options);
  }

  static Path fake(Map<String, String> options) {
    return fake(options, null);
  }

  /**
   * Create a Bio-Formats fake INI file to use for testing.
   * @param options map of the options to assign as part of the fake filename
   * from the allowed keys
   * @param series map of the integer series index and options map (same format
   * as <code>options</code> to add to the fake INI content
   * @see https://docs.openmicroscopy.org/bio-formats/6.4.0/developers/
   * generating-test-images.html#key-value-pairs
   * @return path to the fake INI file that has been created
   */
  static Path fake(Map<String, String> options,
          Map<Integer, Map<String, String>> series)
  {
    return fake(options, series, null);
  }

  static Path fake(Map<String, String> options,
          Map<Integer, Map<String, String>> series,
          Map<String, String> originalMetadata)
  {
    StringBuilder sb = new StringBuilder();
    sb.append("image");
    if (options != null) {
      for (Map.Entry<String, String> kv : options.entrySet()) {
        sb.append("&");
        sb.append(kv.getKey());
        sb.append("=");
        sb.append(kv.getValue());
      }
    }
    sb.append("&");
    try {
      List<String> lines = new ArrayList<String>();
      if (originalMetadata != null) {
        lines.add("[GlobalMetadata]");
        for (String key : originalMetadata.keySet()) {
          lines.add(String.format("%s=%s", key, originalMetadata.get(key)));
        }
      }
      if (series != null) {
        for (int s : series.keySet()) {
          Map<String, String> seriesOptions = series.get(s);
          lines.add(String.format("[series_%d]", s));
          for (String key : seriesOptions.keySet()) {
            lines.add(String.format("%s=%s", key, seriesOptions.get(key)));
          }
        }
      }
      Path ini = Files.createTempFile(sb.toString(), ".fake.ini");
      File iniAsFile = ini.toFile();
      String iniPath = iniAsFile.getAbsolutePath();
      String fakePath = iniPath.substring(0, iniPath.length() - 4);
      Path fake = Paths.get(fakePath);
      File fakeAsFile = fake.toFile();
      Files.write(fake, new byte[]{});
      Files.write(ini, lines);
      iniAsFile.deleteOnExit();
      fakeAsFile.deleteOnExit();
      return ini;
    }
    catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Compare each pixel in each plane in each series of the input fake
   * and output OME-TIFF files.  Sub-resolutions are not checked.
   */
  void iteratePixels() throws Exception {
    try (ImageReader outputReader = new ImageReader()) {
      outputReader.setFlattenedResolutions(false);
      outputReader.setId(outputOmeTiff.toString());
      iteratePixels(outputReader);
    }
  }


  /**
   * Compare each pixel in each plane in each series of the input fake
   * and output OME-TIFF files.  Sub-resolutions are not checked.
   *
   * @param outputReader initialized reader for converted OME-TIFF
   */
  void iteratePixels(ImageReader outputReader) throws Exception {
    try (ImageReader inputReader = new ImageReader()) {
      inputReader.setId(input.toString());

      for (int series=0; series<inputReader.getSeriesCount(); series++) {
        inputReader.setSeries(series);
        outputReader.setSeries(series);

        assertEquals(
          inputReader.getImageCount(), outputReader.getImageCount());
        assertEquals(inputReader.getSizeC(), outputReader.getSizeC());
        for (int plane=0; plane<inputReader.getImageCount(); plane++) {
          Object inputPlane = getPlane(inputReader, plane);
          int[] zct = inputReader.getZCTCoords(plane);
          int outputPlaneIndex = outputReader.getIndex(zct[0], zct[1], zct[2]);
          Object outputPlane = getPlane(outputReader, outputPlaneIndex);

          int inputLength = Array.getLength(inputPlane);
          int outputLength = Array.getLength(outputPlane);
          assertEquals(inputLength, outputLength);
          for (int px=0; px<inputLength; px++) {
            assertEquals(
                Array.get(inputPlane, px), Array.get(outputPlane, px),
                "pixel " + px + ", plane " + plane + ", series " + series);
          }
        }
      }
    }
  }

  /**
   * Get the specified plane as a primitive array.
   *
   * @param reader initialized reader with correct series set
   * @param planeIndex plane to read
   * @return primitive array of pixels
   */
  Object getPlane(ImageReader reader, int planeIndex) throws Exception {
    byte[] rawPlane = reader.openBytes(planeIndex);
    int pixelType = reader.getPixelType();
    return DataTools.makeDataArray(rawPlane,
        FormatTools.getBytesPerPixel(pixelType),
        FormatTools.isFloatingPoint(pixelType),
        reader.isLittleEndian());
  }

  private void assertDefaults(SupportedVersions version) throws Exception {
    FilesystemStore store = new FilesystemStore(output);
    dev.zarr.zarrjava.core.Array series0 =
      dev.zarr.zarrjava.core.Array.open(store.resolve("0/0"));

    if (version.equals(SupportedVersions.NGFF_04)) {
      // check that the correct separator was used by checking
      // that the expected first chunk file exists
      assertTrue(output.resolve("0/0/0/0/0/0/0").toFile().exists());
      // Also ensure we're using the latest .zarray metadata
      ObjectMapper objectMapper = new ObjectMapper();
      JsonNode root = objectMapper.readTree(
          output.resolve("0/0/.zarray").toFile());
      assertEquals("/", root.path("dimension_separator").asText());
      assertTrue(series0 instanceof dev.zarr.zarrjava.v2.Array);
    }
    else if (version.equals(SupportedVersions.NGFF_05) ||
      version.equals(SupportedVersions.NGFF_DEV))
    {
      assertTrue(output.resolve("0/0/c/0/0/0/0/0").toFile().exists());

      assertTrue(series0 instanceof dev.zarr.zarrjava.v3.Array);
      ArrayMetadata metadata =
        ((dev.zarr.zarrjava.v3.Array) series0).metadata();

      DefaultChunkKeyEncoding encoding =
        (DefaultChunkKeyEncoding) metadata.chunkKeyEncoding;
      assertEquals("/",
        encoding.configuration.separator.getValue());
      assertEquals(3, metadata.zarrFormat);
    }
    try (ImageReader reader = new ImageReader()) {
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(2, reader.getResolutionCount());
    }
    iteratePixels();
  }

  /**
   * Test defaults.
   *
   * @param version version parameter for bioformats2raw
   * @param pixelType pixel type for input data (e.g. "uint8")
   */
  @ParameterizedTest
  @MethodSource("getPixelTypeVersions")
  public void testDefaults(SupportedVersions version, String pixelType)
    throws Exception
  {
    input = fake("pixelType", pixelType);
    assertBioFormats2Raw("--ngff-version", version.toString());
    assertTool();
    assertDefaults(version);
  }

  /**
   * Test symlink as the root.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testSymlinkAsRoot(SupportedVersions version) throws Exception {
    assumeTrue(SystemUtils.IS_OS_LINUX);
    input = fake();
    assertBioFormats2Raw("--ngff-version", version.toString());
    Path notASymlink = output.resolveSibling(output.getFileName() + ".old");
    Files.move(output, notASymlink);
    Files.createSymbolicLink(output, notASymlink);
    assertTool();
    assertDefaults(version);
  }

  /**
   * Test series count check.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testSeriesCountCheck(SupportedVersions version) throws Exception {
    input = fake();
    assertBioFormats2Raw("--ngff-version", version.toString());
    if (version.equals(SupportedVersions.NGFF_04)) {
      Files.delete(output.resolve("0").resolve(".zgroup"));
    }
    else if (version.equals(SupportedVersions.NGFF_05) ||
      version.equals(SupportedVersions.NGFF_DEV))
    {
      Files.delete(output.resolve("0").resolve("zarr.json"));
    }
    try {
      assertTool();
    }
    catch (ExecutionException e) {
      testException(FormatException.class, e);
      return;
    }
    fail("Did not throw exception on invalid data");
  }

  /**
   * Test South and East edge padding.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testSouthEastEdgePadding(SupportedVersions version)
    throws Exception
  {
    input = fake();
    assertBioFormats2Raw("-w", "240", "-h", "240",
      "--ngff-version", version.toString());
    assertTool("--compression", "raw");
    try (ImageReader reader = new ImageReader()) {
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(2, reader.getResolutionCount());
      assertEquals(240, reader.getOptimalTileWidth());
      assertEquals(240, reader.getOptimalTileHeight());
      ByteBuffer plane = ByteBuffer.wrap(reader.openBytes(0));
      assertEquals(512 * 512, plane.capacity());
      int offset = 0;
      for (int y = 0; y < reader.getSizeY(); y++) {
        offset = (y * 512) + 511;
        assertEquals(255, Byte.toUnsignedInt(plane.get(offset)));
      }
    }
    try (TiffParser tiffParser = new TiffParser(outputOmeTiff.toString())) {
      IFDList mainIFDs = tiffParser.getMainIFDs();
      assertEquals(1, mainIFDs.size());
      int tileSize = 240 * 240;
      assertArrayEquals(new long[] {
        tileSize, tileSize, tileSize,  // Row 1
        tileSize, tileSize, tileSize,  // Row 2
        tileSize, tileSize, tileSize   // Row 3
      }, mainIFDs.get(0).getStripByteCounts());
    }
    iteratePixels();
  }

  /**
   * Test edge padding uint16.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testEdgePaddingUint16(SupportedVersions version)
    throws Exception
  {
    input = fake("pixelType", "uint16");
    assertBioFormats2Raw("-w", "240", "-h", "240",
      "--ngff-version", version.toString());
    assertTool("--compression", "raw");
    try (ImageReader reader = new ImageReader()) {
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(2, reader.getResolutionCount());
      assertEquals(240, reader.getOptimalTileWidth());
      assertEquals(240, reader.getOptimalTileHeight());
      boolean le = reader.isLittleEndian();
      ByteOrder order = le ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN;
      ByteBuffer bytes = ByteBuffer.wrap(reader.openBytes(0)).order(order);
      ShortBuffer plane = bytes.asShortBuffer();
      assertEquals(512 * 512, plane.capacity());
      int offset = 0;
      for (int y = 0; y < reader.getSizeY(); y++) {
        offset = (y * 512) + 511;
        assertEquals(511, Short.toUnsignedInt(plane.get(offset)));
      }
    }
    try (TiffParser tiffParser = new TiffParser(outputOmeTiff.toString())) {
      IFDList mainIFDs = tiffParser.getMainIFDs();
      assertEquals(1, mainIFDs.size());
      int tileSize = 240 * 240 * 2;
      assertArrayEquals(new long[] {
        tileSize, tileSize, tileSize,  // Row 1
        tileSize, tileSize, tileSize,  // Row 2
        tileSize, tileSize, tileSize   // Row 3
      }, mainIFDs.get(0).getStripByteCounts());
    }
    iteratePixels();
  }

  /**
   * Test 17x19 tile size with uint16 data.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testOddTileSize(SupportedVersions version) throws Exception {
    input = fake("pixelType", "uint16");
    assertBioFormats2Raw("-w", "17", "-h", "19",
      "--ngff-version", version.toString());
    assertTool("--compression", "raw");
    iteratePixels();

    try (TiffParser parser = new TiffParser(outputOmeTiff.toString())) {
      IFDList mainIFDs = parser.getMainIFDs();
      assertEquals(1, mainIFDs.size());
      int tileSize = 32 * 32 * 2;
      long[] tileByteCounts = mainIFDs.get(0).getStripByteCounts();
      assertEquals(256, tileByteCounts.length);
      for (long count : tileByteCounts) {
        assertEquals(tileSize, count);
      }
    }
  }

  /**
   * Test 128x128 tile size with 497x498 image.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testOddImageSize(SupportedVersions version) throws Exception {
    input = fake("sizeX", "497", "sizeY", "498", "pixelType", "uint16");
    assertBioFormats2Raw("-w", "128", "-h", "128",
      "--ngff-version", version.toString());
    assertTool();
    iteratePixels();
  }

  /**
   * Test RGB with multiple timepoints.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testRGBMultiT(SupportedVersions version) throws Exception {
    input = fake("sizeC", "3", "sizeT", "5", "rgb", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());
    assertTool("--rgb");
    iteratePixels();
    try (ImageReader reader = new ImageReader()) {
      ServiceFactory sf = new ServiceFactory();
      OMEXMLService xmlService = sf.getInstance(OMEXMLService.class);
      OMEXMLMetadata metadata = xmlService.createOMEXMLMetadata();
      reader.setMetadataStore(metadata);
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(
          3, metadata.getPixelsSizeC(0).getNumberValue());
      assertEquals(1, metadata.getChannelCount(0));

      checkRGBChannel(metadata, 0, 0);
    }
    checkRGBIFDs();
  }

  /**
   * Test RGB with multiple channels.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testRGBMultiC(SupportedVersions version) throws Exception {
    input = fake("sizeC", "12", "rgb", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());
    assertTool("--rgb");
    iteratePixels();
    try (ImageReader reader = new ImageReader()) {
      ServiceFactory sf = new ServiceFactory();
      OMEXMLService xmlService = sf.getInstance(OMEXMLService.class);
      OMEXMLMetadata metadata = xmlService.createOMEXMLMetadata();
      reader.setMetadataStore(metadata);
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(
          12, metadata.getPixelsSizeC(0).getNumberValue());
      assertEquals(4, metadata.getChannelCount(0));

      for (int c=0; c<metadata.getChannelCount(0); c++) {
        checkRGBChannel(metadata, 0, c);
      }
    }
    checkRGBIFDs();
  }

  /**
   * Test RGB with channel metadata.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testRGBChannelMetadata(SupportedVersions version)
    throws Exception
  {
    Map<String, String> options = new HashMap<String, String>();
    options.put("sizeC", "3");
    options.put("rgb", "3");
    options.put("color_0", "16711935");
    Map<Integer, Map<String, String>> series =
        new HashMap<Integer, Map<String, String>>();
    Map<String, String> series0 = new HashMap<String, String>();
    series0.put("ChannelName_0", "FITC");
    series.put(0, series0);
    input = fake(options, series);
    assertBioFormats2Raw("--ngff-version", version.toString());
    assertTool("--rgb");
    iteratePixels();
    try (ImageReader reader = new ImageReader()) {
      ServiceFactory sf = new ServiceFactory();
      OMEXMLService xmlService = sf.getInstance(OMEXMLService.class);
      OMEXMLMetadata metadata = xmlService.createOMEXMLMetadata();
      reader.setMetadataStore(metadata);
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(
          3, metadata.getPixelsSizeC(0).getNumberValue());
      assertEquals(1, metadata.getChannelCount(0));
      checkRGBChannel(metadata, 0, 0);
    }
    checkRGBIFDs();
  }

  /**
   * Test TIFF metadata.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testMetadata(SupportedVersions version) throws Exception {
    input = fake("physicalSizeX", "0.5", "physicalSizeY", "0.6");
    assertBioFormats2Raw("--ngff-version", version.toString());
    assertTool();

    try (TiffParser parser = new TiffParser(outputOmeTiff.toString())) {
      IFDList mainIFDs = parser.getMainIFDs();
      assertEquals(1, mainIFDs.size());
      IFD ifd = mainIFDs.get(0);
      assertEquals(ifd.getXResolution(), 0.5, 0.0001);
      assertEquals(ifd.getYResolution(), 0.6, 0.0001);
    }
  }

  /**
   * Test small plate.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testPlate(SupportedVersions version) throws Exception {
    input =
      fake("plateRows", "2", "plateCols", "3", "fields", "4", "sizeC", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());
    assertTool();
    iteratePixels();
    try (ImageReader reader = new ImageReader()) {
      ServiceFactory sf = new ServiceFactory();
      OMEXMLService xmlService = sf.getInstance(OMEXMLService.class);
      OMEXMLMetadata metadata = xmlService.createOMEXMLMetadata();
      reader.setMetadataStore(metadata);
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(24, reader.getSeriesCount());
      assertEquals(24, metadata.getImageCount());
      assertEquals(1, metadata.getPlateCount());
    }
  }

  /**
   * Test single image no HCS.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testSingleImageNoHCS(SupportedVersions version) throws Exception {
    input =
      fake("plateRows", "2", "plateCols", "3", "fields", "4", "sizeC", "3");
    assertBioFormats2Raw(
      "--series", "0", "--no-hcs", "--ngff-version", version.toString());
    assertTool();
    try (ImageReader reader = new ImageReader()) {
      ServiceFactory sf = new ServiceFactory();
      OMEXMLService xmlService = sf.getInstance(OMEXMLService.class);
      OMEXMLMetadata metadata = xmlService.createOMEXMLMetadata();
      reader.setMetadataStore(metadata);
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(1, reader.getSeriesCount());
      assertEquals(1, metadata.getImageCount());
      assertEquals(0, metadata.getPlateCount());
    }
  }

  /**
   * Test splitting series into separate files.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testSplitFiles(SupportedVersions version) throws Exception {
    input =
      fake("plateRows", "2", "plateCols", "3", "fields", "4", "sizeC", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());
    assertTool(24, 24, "--split");

    try (ImageReader reader = new ImageReader()) {
      ServiceFactory sf = new ServiceFactory();
      OMEXMLService xmlService = sf.getInstance(OMEXMLService.class);
      OMEXMLMetadata metadata = xmlService.createOMEXMLMetadata();
      reader.setMetadataStore(metadata);
      reader.setFlattenedResolutions(false);

      // --split should always produce a companion OME-XML file
      // with BinaryOnly OME-TIFFs
      reader.setId(output.resolve("output").toString() + ".companion.ome");

      assertEquals(reader.getUsedFiles().length, 25);
      assertEquals(reader.getSeriesCount(), 24);
      assertEquals(1, metadata.getPlateCount());
      assertEquals(24, metadata.getImageCount());

      iteratePixels(reader);
    }
  }

  /**
   * Test splitting planes into separate files.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testSplitPlanes(SupportedVersions version) throws Exception {
    input =
      fake("plateRows", "2", "plateCols", "3", "fields", "4", "sizeC", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());
    assertTool(24, 72, "--split-planes");

    try (ImageReader reader = new ImageReader()) {
      ServiceFactory sf = new ServiceFactory();
      OMEXMLService xmlService = sf.getInstance(OMEXMLService.class);
      OMEXMLMetadata metadata = xmlService.createOMEXMLMetadata();
      reader.setMetadataStore(metadata);
      reader.setFlattenedResolutions(false);

      // --split-planes should always produce a companion OME-XML file
      // with BinaryOnly OME-TIFFs
      reader.setId(output.resolve("output").toString() + ".companion.ome");

      assertEquals(reader.getUsedFiles().length, 73);
      assertEquals(reader.getSeriesCount(), 24);
      assertEquals(1, metadata.getPlateCount());
      assertEquals(24, metadata.getImageCount());

      iteratePixels(reader);
    }
  }

  /**
   * Test what happens when the split-by-series and split-by-plane
   * options are used together.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testBothSplitOptions(SupportedVersions version) throws Exception {
    input =
      fake("plateRows", "2", "plateCols", "3", "fields", "4", "sizeC", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());
    // expect --split-planes to take precedence
    assertTool(24, 72, "--split", "--split-planes");

    try (ImageReader reader = new ImageReader()) {
      ServiceFactory sf = new ServiceFactory();
      OMEXMLService xmlService = sf.getInstance(OMEXMLService.class);
      OMEXMLMetadata metadata = xmlService.createOMEXMLMetadata();
      reader.setMetadataStore(metadata);
      reader.setFlattenedResolutions(false);

      // --split-planes should always produce a companion OME-XML file
      // with BinaryOnly OME-TIFFs
      reader.setId(output.resolve("output").toString() + ".companion.ome");

      assertEquals(reader.getUsedFiles().length, 73);
      assertEquals(reader.getSeriesCount(), 24);
      assertEquals(1, metadata.getPlateCount());
      assertEquals(24, metadata.getImageCount());

      iteratePixels(reader);
    }
  }

  /**
   * Test RGB with multiple channels using API instead of command line.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testOptionsAPI(SupportedVersions version) throws Exception {
    input = fake("sizeC", "12", "rgb", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());

    outputOmeTiff = output.resolve("output.ome.tiff");
    PyramidFromDirectoryWriter apiConverter = new PyramidFromDirectoryWriter();
    CommandLine cmd = new CommandLine(apiConverter);
    cmd.parseArgs();

    apiConverter.setInputPath(output.toString());
    apiConverter.setOutputPath(outputOmeTiff.toString());
    apiConverter.setCompression(CompressionType.UNCOMPRESSED);
    apiConverter.setRGB(true);
    apiConverter.call();

    iteratePixels();
    checkRGBIFDs();

    // overwrite the same output OME-TIFF, but with different plane count
    input = fake("sizeT", "10");
    output = output.resolve("second-test");
    assertBioFormats2Raw("--ngff-version", version.toString());

    apiConverter = new PyramidFromDirectoryWriter();
    cmd = new CommandLine(apiConverter);
    cmd.parseArgs();

    apiConverter.setInputPath(output.toString());
    apiConverter.setOutputPath(outputOmeTiff.toString());
    apiConverter.setOverwrite(true);
    apiConverter.call();

    iteratePixels();
  }

  /**
   * Test resetting options to their default values.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testResetAPI(SupportedVersions version) throws Exception {
    input = fake("sizeC", "12", "rgb", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());

    outputOmeTiff = output.resolve("output.ome.tiff");

    // make sure default options are set
    PyramidFromDirectoryWriter apiConverter = new PyramidFromDirectoryWriter();
    CommandLine cmd = new CommandLine(apiConverter);
    cmd.parseArgs();

    assertEquals(apiConverter.getInputPath(), null);
    assertEquals(apiConverter.getOutputPath(), null);
    assertEquals(apiConverter.getCompression(), CompressionType.LZW);
    assertEquals(apiConverter.getRGB(), false);
    assertEquals(apiConverter.getLegacyTIFF(), false);
    assertEquals(apiConverter.getSplitTIFFs(), false);

    // override default options, as though to start a conversion
    apiConverter.setInputPath(output.toString());
    apiConverter.setOutputPath(outputOmeTiff.toString());
    apiConverter.setCompression(CompressionType.UNCOMPRESSED);
    apiConverter.setRGB(true);

    // change our minds and reset the options to defaults again
    cmd.parseArgs();

    assertEquals(apiConverter.getInputPath(), null);
    assertEquals(apiConverter.getOutputPath(), null);
    assertEquals(apiConverter.getCompression(), CompressionType.LZW);
    assertEquals(apiConverter.getRGB(), false);
    assertEquals(apiConverter.getLegacyTIFF(), false);
    assertEquals(apiConverter.getSplitTIFFs(), false);

    // update options, make sure they were set, and actually convert
    apiConverter.setInputPath(output.toString());
    apiConverter.setOutputPath(outputOmeTiff.toString());
    apiConverter.setCompression(CompressionType.UNCOMPRESSED);
    apiConverter.setRGB(true);

    assertEquals(apiConverter.getInputPath(), output.toString());
    assertEquals(apiConverter.getOutputPath(), outputOmeTiff.toString());
    assertEquals(apiConverter.getCompression(),
      CompressionType.UNCOMPRESSED);
    assertEquals(apiConverter.getRGB(), true);

    apiConverter.call();

    iteratePixels();
  }

  /**
   * Test "--quality" command line option.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testCompressionQuality(SupportedVersions version)
    throws Exception
  {
    input = fake("sizeC", "3", "rgb", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());
    assertTool("--compression", "JPEG-2000", "--quality", "0.25", "--rgb");

    try (ImageReader reader = new ImageReader()) {
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(1, reader.getSeriesCount());
      assertEquals(3, reader.getRGBChannelCount());
    }
    checkRGBIFDs();
  }

 /**
   * Test specific compression types.
   *
   * @param version version parameter for bioformats2raw
   * @param type compression type
   */
  @ParameterizedTest
  @MethodSource("getCompressionTypeVersions")
  public void testCompressionTypes(SupportedVersions version,
    CompressionType type)
    throws Exception
  {
    input = fake();
    assertBioFormats2Raw("--ngff-version", version.toString());
    assertTool("--compression", type.getName());

    try (ImageReader reader = new ImageReader()) {
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(1, reader.getSeriesCount());
      assertEquals(1, reader.getRGBChannelCount());

      try (TiffParser parser = new TiffParser(outputOmeTiff.toString())) {
        for (IFD ifd : parser.getMainIFDs()) {
          assertEquals(type.getTIFFCompression(), ifd.getCompression());
        }
      }
    }
  }

  /**
   * Test "--version" with no other arguments.
   * Does not test the version values, just makes sure that an exception
   * is not thrown.
   */
  @Test
  public void testVersionOnly() throws Exception {
    CommandLine.call(
      new PyramidFromDirectoryWriter(), new String[] {"--version"});
  }

  /**
   * Test conversion of a single multiscales, similar to a label image.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testLabelImage(SupportedVersions version) throws Exception {
    input = fake("sizeX", "2000", "sizeY", "1500");
    assertBioFormats2Raw("--ngff-version", version.toString());
    output = output.resolve("0");
    assertTool("-f", input.toString());
    iteratePixels();
  }

  /**
   * Test conversion of a single multiscales (similar to label image),
   * but intentionally provide incorrect XY metadata.
   * Conversion is expected to fail in this case.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testLabelImageWrongSize(SupportedVersions version)
    throws Exception
  {
    input = fake("sizeX", "2000", "sizeY", "1500");
    assertBioFormats2Raw("--ngff-version", version.toString());
    output = output.resolve("0");
    try {
      assertTool("-f", "test.fake");
    }
    catch (ExecutionException e) {
      testException(FormatException.class, e);
      return;
    }
    fail("Did not throw exception on invalid data");
  }

  /**
   * Test conversion of a single multiscales (similar to label image),
   * but intentionally provide incorrect T metadata.
   * Conversion is expected to fail in this case.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testLabelImageWrongT(SupportedVersions version) throws Exception {
    input = fake();
    assertBioFormats2Raw("--ngff-version", version.toString());
    output = output.resolve("0");
    try {
      assertTool("-f", fake("sizeT", "5").toString());
    }
    catch (ExecutionException e) {
      testException(FormatException.class, e);
      return;
    }
    fail("Did not throw exception on invalid data");
  }

  /**
   * Test conversion of a single multiscales (similar to label image),
   * but intentionally provide incorrect Z metadata.
   * Conversion is expected to fail in this case.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testLabelImageWrongZ(SupportedVersions version) throws Exception {
    input = fake();
    assertBioFormats2Raw("--ngff-version", version.toString());
    output = output.resolve("0");
    try {
      assertTool("-f", fake("sizeZ", "4").toString());
    }
    catch (ExecutionException e) {
      testException(FormatException.class, e);
      return;
    }
    fail("Did not throw exception on invalid data");
  }

  /**
   * Test conversion of single multiscales (label image), where the provided
   * metadata has more channels than the Zarr.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testLabelImageExtraMetadataChannels(SupportedVersions version)
    throws Exception
  {
    input = fake("sizeX", "2000", "sizeY", "1500");
    assertBioFormats2Raw("--ngff-version", version.toString());
    output = output.resolve("0");

    Path metadata = fake("sizeX", "2000", "sizeY", "1500", "sizeC", "3");
    assertTool("-f", metadata.toString());
    iteratePixels();
  }

  /**
   * Test conversion of single multiscales (label image), where the provided
   * metadata has fewer channels than the Zarr.
   * Extra channels should be inserted into the metadata.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testLabelImageNotEnoughMetadataChannels(SupportedVersions version)
    throws Exception
  {
    input = fake("sizeX", "2000", "sizeY", "1500", "sizeC", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());
    output = output.resolve("0");

    Path metadata = fake("sizeX", "2000", "sizeY", "1500", "sizeC", "1");
    assertTool("-f", metadata.toString());
    iteratePixels();
  }

  /**
   * Test conversion of single multiscales (label image), where the provided
   * metadata has different pixel type and endianness compared to the Zarr.
   * Pixel type and endianness should be inherited from the Zarr,
   * otherwise the output data is likely to be incorrect.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testLabelImagePixelTypeMismatch(SupportedVersions version)
    throws Exception
  {
    input = fake("sizeX", "2000", "sizeY", "1500",
      "pixelType", "uint16", "little", "true");
    assertBioFormats2Raw("--ngff-version", version.toString());
    output = output.resolve("0");

    Path metadata = fake("sizeX", "2000", "sizeY", "1500",
      "pixelType", "uint8", "little", "false");
    assertTool("-f", metadata.toString());
    iteratePixels();
  }

  /**
   * Test conversion of single multiscales (label image) with 3 channels
   * and RGB output.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testRGBLabelImage(SupportedVersions version) throws Exception {
    input = fake("sizeC", "3", "rgb", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());
    output = output.resolve("0");
    assertTool("--rgb", "-f", input.toString());
    iteratePixels();
    try (ImageReader reader = new ImageReader()) {
      ServiceFactory sf = new ServiceFactory();
      OMEXMLService xmlService = sf.getInstance(OMEXMLService.class);
      OMEXMLMetadata metadata = xmlService.createOMEXMLMetadata();
      reader.setMetadataStore(metadata);
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(3, metadata.getPixelsSizeC(0).getNumberValue());
      assertEquals(1, metadata.getChannelCount(0));
      checkRGBChannel(metadata, 0, 0);
    }
    checkRGBIFDs();
  }

  /**
   * Test conversion of single multiscales (label image) with 3 channels
   * and RGB output, and mismatching input channel counts.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testRGBLabelImageDifferentC(SupportedVersions version)
    throws Exception
  {
    input = fake("sizeC", "3", "rgb", "3");
    assertBioFormats2Raw("--ngff-version", version.toString());
    output = output.resolve("0");
    assertTool("--rgb", "-f", fake("sizeC", "4").toString());
    iteratePixels();
    try (ImageReader reader = new ImageReader()) {
      ServiceFactory sf = new ServiceFactory();
      OMEXMLService xmlService = sf.getInstance(OMEXMLService.class);
      OMEXMLMetadata metadata = xmlService.createOMEXMLMetadata();
      reader.setMetadataStore(metadata);
      reader.setFlattenedResolutions(false);
      reader.setId(outputOmeTiff.toString());
      assertEquals(3, metadata.getPixelsSizeC(0).getNumberValue());
      assertEquals(1, metadata.getChannelCount(0));

      checkRGBChannel(metadata, 0, 0);
    }
    checkRGBIFDs();
  }

  /**
   * Test conversion of 2D (instead of 5D) Zarr.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testCompact2D(SupportedVersions version) throws Exception {
    input = fake();
    assertBioFormats2Raw("--compact", "--ngff-version", version.toString());
    assertTool();
    iteratePixels();
  }

  /**
   * Test conversion of 3D (instead of 5D) Zarr.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testCompact3D(SupportedVersions version) throws Exception {
    input = fake("sizeZ", "10");
    assertBioFormats2Raw("--compact", "--ngff-version", version.toString());
    assertTool();
    iteratePixels();
  }

  /**
   * Test conversion of 3D (instead of 5D) Zarr with RGB.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testCompact3DRGB(SupportedVersions version) throws Exception {
    input = fake("sizeC", "3", "rgb", "3");
    assertBioFormats2Raw("--compact", "--ngff-version", version.toString());
    assertTool("--rgb");
    iteratePixels();
    checkRGBIFDs();
  }

  /**
   * Test conversion of 4D (instead of 5D) Zarr.
   *
   * @param version version parameter for bioformats2raw
   */
  @ParameterizedTest
  @MethodSource("getVersions")
  public void testCompact4D(SupportedVersions version) throws Exception {
    input = fake("sizeT", "4", "sizeZ", "2");
    assertBioFormats2Raw("--compact", "--ngff-version", version.toString());
    assertTool();
    iteratePixels();
  }

  static Stream<Arguments> getModuloFiles() {
    return Stream.of(
      Arguments.of("mini-moduloC.ome.tiff"),
      Arguments.of("mini-flim-moduloC.ome.tiff"),
      Arguments.of("mini-flim-moduloT.ome.tiff"),
      Arguments.of("mini-spim-moduloZ.ome.tiff")
    );
  }

  /**
   * Test conversion of input data with modulo dimensions.
   *
   * @param file relative name of modulo test file
   */
  @ParameterizedTest
  @MethodSource("getModuloFiles")
  public void testModuloSupport(String file) throws Exception {
    input = Paths.get(this.getClass().getResource(file).toURI());
    assertBioFormats2Raw(
      "--ngff-version", SupportedVersions.NGFF_DEV.toString());
    assertTool();
    iteratePixels();
  }

  /**
   * Test conversion of input data with compact modulo dimensions.
   *
   * @param file relative name of modulo test file
   */
  @ParameterizedTest
  @MethodSource("getModuloFiles")
  public void testCompactModuloSupport(String file) throws Exception {
    input = Paths.get(this.getClass().getResource(file).toURI());
    assertBioFormats2Raw("--compact",
      "--ngff-version", SupportedVersions.NGFF_DEV.toString());
    assertTool();
    iteratePixels();
  }

  /**
   * Test writing to an existing OME-TIFF file.
   */
  @Test
  public void testSingleExisting() throws Exception {
    // run one conversion to make sure file exists
    input = fake("sizeZ", "3");
    assertBioFormats2Raw();
    assertTool();
    iteratePixels();

    // now run again to make sure conversion fails on existing file
    try {
      assertTool();
    }
    catch (ExecutionException e) {
      testException(IOException.class, e);
      return;
    }
    fail("Did not throw exception on existing file");
  }

  /**
   * Test writing to an existing OME-TIFF file, when the "--split"
   * option was used.
   */
  @Test
  public void testSplitExisting() throws Exception {
    // run one conversion to make sure files exist
    input = fake("series", "4");
    assertBioFormats2Raw();
    assertTool(4, 4, "--split");

    try (ImageReader reader = new ImageReader()) {
      reader.setFlattenedResolutions(false);
      reader.setId(output.resolve("output").toString() + ".companion.ome");
      iteratePixels(reader);
    }

    // now run again to make sure conversion fails on existing file
    try {
      assertTool(4, 4, "--split");
    }
    catch (ExecutionException e) {
      testException(IOException.class, e);
      return;
    }
    fail("Did not throw exception on existing file");
  }

  /**
   * Test writing to an existing OME-TIFF file, when the "--split-planes"
   * option was used.
   */
  @Test
  public void testSplitPlanesExisting() throws Exception {
    // run one conversion to make sure files exist
    input = fake("sizeZ", "3");
    assertBioFormats2Raw();
    assertTool(1, 3, "--split-planes");

    try (ImageReader reader = new ImageReader()) {
      reader.setFlattenedResolutions(false);
      reader.setId(output.resolve("output").toString() + ".companion.ome");
      iteratePixels(reader);
    }

    // now run again to make sure conversion fails on existing file
    try {
      assertTool(1, 3, "--split-planes");
    }
    catch (ExecutionException e) {
      testException(IOException.class, e);
      return;
    }
    fail("Did not throw exception on existing file");
  }

  /**
   * Test overwriting an existing OME-TIFF file.
   */
  @Test
  public void testSingleOverwrite() throws Exception {
    // run one conversion to make sure file exists
    input = fake("sizeZ", "3");
    assertBioFormats2Raw();
    assertTool();
    iteratePixels();

    assertTool("--overwrite");
    iteratePixels();
  }

  /**
   * Test overwriting an existing OME-TIFF file,
   * when the "--split" option was used.
   */
  @Test
  public void testSplitOverwrite() throws Exception {
    // run one conversion to make sure files exist
    input = fake("series", "4");
    assertBioFormats2Raw();
    assertTool(4, 4, "--split");

    try (ImageReader reader = new ImageReader()) {
      reader.setFlattenedResolutions(false);
      reader.setId(output.resolve("output").toString() + ".companion.ome");
      iteratePixels(reader);
    }

    assertTool(4, 4, "--split", "--overwrite");

    try (ImageReader reader = new ImageReader()) {
      reader.setFlattenedResolutions(false);
      reader.setId(output.resolve("output").toString() + ".companion.ome");
      iteratePixels(reader);
    }
  }

  /**
   * Test overwriting an existing OME-TIFF file,
   * when the "--split" option was used.
   */
  @Test
  public void testSplitPlanesOverwrite() throws Exception {
    // run one conversion to make sure files exist
    input = fake("sizeZ", "3");
    assertBioFormats2Raw();
    assertTool(1, 3, "--split-planes");

    try (ImageReader reader = new ImageReader()) {
      reader.setFlattenedResolutions(false);
      reader.setId(output.resolve("output").toString() + ".companion.ome");
      iteratePixels(reader);
    }

    assertTool(1, 3, "--split-planes", "--overwrite");

    try (ImageReader reader = new ImageReader()) {
      reader.setFlattenedResolutions(false);
      reader.setId(output.resolve("output").toString() + ".companion.ome");
      iteratePixels(reader);
    }
  }

  private void checkRGBIFDs() throws FormatException, IOException {
    try (TiffParser parser = new TiffParser(outputOmeTiff.toString())) {
      IFDList mainIFDs = parser.getMainIFDs();
      for (IFD ifd : mainIFDs) {
        assertEquals(1, ifd.getPlanarConfiguration());
        assertEquals(3, ifd.getSamplesPerPixel());

        IFDList subresolutions = parser.getSubIFDs(ifd);
        for (IFD subres : subresolutions) {
          assertEquals(1, subres.getPlanarConfiguration());
          assertEquals(3, ifd.getSamplesPerPixel());
        }
      }
    }
  }

  private void checkRGBChannel(OMEXMLMetadata metadata, int image, int c) {
    assertEquals(
        3, metadata.getChannelSamplesPerPixel(image, c).getNumberValue());
    assertNull(metadata.getChannelColor(image, c));
    assertNull(metadata.getChannelEmissionWavelength(image, c));
    assertNull(metadata.getChannelExcitationWavelength(image, c));
    assertNull(metadata.getChannelName(image, c));
  }

  /**
   * Check that the underlying cause of an exception matches the given class.
   * This is used to check that e.g. RuntimeException wraps an underlying
   * FormatException as expected.
   *
   * @param cause Class of expected underlying exception
   * @param e exception that was thrown
   */
  private void testException(Class cause, Exception e) {
    assertEquals(cause, e.getCause().getCause().getClass());
  }

}
