import com.sun.source.tree.*;
import com.sun.source.util.JavacTask;
import com.sun.source.util.TreeScanner;
import java.io.*;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.jar.JarFile;
import java.util.stream.Collectors;
import javax.tools.*;

/** Read OMS declarations directly from the two published source archives using the JDK parser. */
class HmInventory {
  record Port(String name, String type, String direction, String unit) {
    String signature() { return name + ": " + type + (unit.isEmpty() ? "" : " [" + unit + "]"); }
  }

  record Module(String name, String parent, boolean executable, List<Port> ports, Usage usage) {}

  /** Direct source evidence only. A call in a helper or a dynamically chosen band needs human review. */
  static final class Usage extends TreeScanner<Void,Void> {
    final Set<String> bands = new TreeSet<>(), grids = new TreeSet<>(), memory = new TreeSet<>(), neighbors = new TreeSet<>();
    static final Set<String> SAMPLES = Set.of("getSample", "getSampleFloat", "getSampleDouble", "setSample");
    static final Set<String> GRID = Set.of("getRegionParamsFromGridCoverage", "getRegionMap", "getGridGeometry",
        "worldToGrid", "gridToWorld", "getGridToCRS", "getGridToCRS2D", "resample", "reproject");
    static final Set<String> BUFFERS = Set.of("createWritableRaster", "createWritableRasterFromArray",
        "renderedImage2WritableRaster", "renderedImage2DoubleWritableRaster", "renderedImage2DoubleArray");
    static final Set<String> NEIGHBORS = Set.of("goDownstream", "go_downstream", "getEnteringNodes", "getEnteringFlow",
        "getValidSurroundingNodes", "getSurroundingMin", "getValidSurroundingPoints", "getSurroundingCells",
        "getWindow", "getWindowDouble", "getNeighbours", "getNeighbourd", "getDownStreamLink", "sumDownstream");

    @Override public Void visitMethodInvocation(MethodInvocationTree call, Void unused) {
      String name = call.getMethodSelect() instanceof MemberSelectTree member
          ? member.getIdentifier().toString() : call.getMethodSelect().toString();
      if (SAMPLES.contains(name) && call.getArguments().size() >= 3)
        bands.add(name + " band " + compact(call.getArguments().get(2).toString()));
      if (GRID.contains(name)) grids.add(name);
      if (BUFFERS.contains(name)) memory.add(name);
      if (NEIGHBORS.contains(name)) neighbors.add(name);
      return super.visitMethodInvocation(call, unused);
    }

    @Override public Void visitNewArray(NewArrayTree array, Void unused) {
      if (!array.getDimensions().isEmpty()) {
        String dimensions = array.getDimensions().stream().map(Object::toString)
            .collect(Collectors.joining("][", "[", "]"));
        memory.add(compact(array.getType() + dimensions));
      }
      return super.visitNewArray(array, unused);
    }

    static String compact(String expression) {
      String line = expression.replaceAll("\\s+", " ");
      return line.length() > 64 ? line.substring(0, 61) + "..." : line;
    }

    void include(Usage parent) {
      bands.addAll(parent.bands); grids.addAll(parent.grids);
      memory.addAll(parent.memory); neighbors.addAll(parent.neighbors);
    }

    static String evidence(Set<String> examples, String absent) {
      if (examples.isEmpty()) return absent;
      var excerpt = examples.stream().limit(5).collect(Collectors.joining(" | "));
      return examples.size() <= 5 ? excerpt : excerpt + " | +" + (examples.size() - 5) + " more";
    }

    List<String> unreviewed(Collection<Port> ports) {
      var units = new TreeSet<String>();
      var rasterInputs = new TreeSet<String>();
      for (var port : ports) {
        if (!port.unit.isEmpty()) units.add(port.name + " [" + port.unit + "]");
        if (port.name.matches("(?i)(p|in|out)?bands?(index|number|name)?")) bands.add("parameter " + port.name);
        if (port.direction.equals("In") && (port.type.contains("GridCoverage") || port.type.contains("HMRaster")
            || port.type.contains("RenderedImage") || port.type.contains("Raster>") || port.type.endsWith("Raster")))
          rasterInputs.add(port.name);
      }
      String grid = evidence(grids, "alignment unspecified");
      if (!rasterInputs.isEmpty()) grid = "raster inputs " + String.join(", ", rasterInputs) + " / " + grid;
      return List.of("", evidence(units, "no @Unit declaration"), evidence(bands, "band policy unspecified"), grid,
          evidence(memory, "working set unspecified"), evidence(neighbors, "neighborhood unspecified"));
    }
  }

  static String annotation(ModifiersTree modifiers, String name) {
    for (var annotation : modifiers.getAnnotations()) {
      String type = annotation.getAnnotationType().toString();
      if (type.equals(name) || type.endsWith("." + name)) return annotation.getArguments().toString();
    }
    return null;
  }

  static void parse(Path jar, Map<String,Module> modules) throws IOException {
    var sources = new ArrayList<JavaFileObject>();
    try (var zip = new JarFile(jar.toFile())) {
      for (var entry : Collections.list(zip.entries())) {
        if (!entry.getName().endsWith(".java")) continue;
        String code;
        try (var input = zip.getInputStream(entry)) { code = new String(input.readAllBytes(), StandardCharsets.UTF_8); }
        sources.add(new SimpleJavaFileObject(URI.create("string:///" + entry.getName()), JavaFileObject.Kind.SOURCE) {
          public CharSequence getCharContent(boolean ignoreEncodingErrors) { return code; }
        });
      }
    }
    var compiler = ToolProvider.getSystemJavaCompiler();
    try (var files = compiler.getStandardFileManager(null, Locale.ROOT, StandardCharsets.UTF_8)) {
      var task = (JavacTask) compiler.getTask(null, files, null, List.of("-proc:none"), null, sources);
      for (var file : task.parse()) for (var declaration : file.getTypeDecls()) {
        if (!(declaration instanceof ClassTree type)) continue;
        var ports = new ArrayList<Port>();
        boolean execute = false;
        var usage = new Usage();
        for (var member : type.getMembers()) {
          if (member instanceof MethodTree method) {
            if (annotation(method.getModifiers(), "Execute") != null) execute = true;
            usage.scan(method.getBody(), null);
          }
          if (!(member instanceof VariableTree field)) continue;
          var modifiers = field.getModifiers();
          var unit = annotation(modifiers, "Unit");
          for (String direction : List.of("In","Out")) if (annotation(modifiers, direction) != null)
            ports.add(new Port(field.getName().toString(), field.getType().toString(), direction,
                unit == null ? "" : unit.replace("\"", "")));
        }
        String pkg = file.getPackageName().toString();
        String parent = Objects.toString(type.getExtendsClause(), "");
        if (!parent.isEmpty() && !parent.contains(".")) {
          String simple = parent;
          parent = file.getImports().stream().map(i -> i.getQualifiedIdentifier().toString())
              .filter(i -> i.endsWith("." + simple)).findFirst().orElse(pkg + "." + simple);
        }
        String name = pkg + "." + type.getSimpleName();
        modules.put(name, new Module(name, parent, execute, ports, usage));
      }
    }
  }

  static String ports(Map<String,Port> fields, String direction) {
    return fields.values().stream().filter(p -> p.direction.equals(direction)).map(Port::signature).collect(Collectors.joining(" | "));
  }

  public static void main(String[] args) throws Exception {
    if (args.length != 2) throw new IllegalArgumentException("Expected hm-gears and hm-hmachine source JAR paths");
    var reviewed = new TreeMap<String,String[]>();
    for (var line : Files.readAllLines(Path.of("tools/hm-reviewed.tsv")).stream().skip(1).toList()) {
      var row = line.split("\t", -1);
      if (row.length != 8 || reviewed.put(row[0], row) != null) throw new IllegalArgumentException(line);
    }
    var modules = new TreeMap<String,Module>();
    for (String jar : args) parse(Path.of(jar), modules);
    var inventory = new ArrayList<String>();
    inventory.add("Java class\tOMS inputs\tOMS outputs\tActor verb\tUnits\tBands\tAlignment\tMemory\tNeighborhood\tReview status");
    var found = new HashSet<String>();
    var descriptors = new ArrayList<String>(List.of("package org.integratedmodelling.geospatial.library;", "",
        "/** Generated from tools/hm-reviewed.tsv by tools/HmInventory.java. */", "final class HMDescriptors {",
        "  private HMDescriptors() {}"));
    for (var module : modules.values()) {
      var fields = new LinkedHashMap<String,Port>();
      var visited = new HashSet<String>();
      boolean executable = false;
      var usage = new Usage();
      for (var ancestor = module; ancestor != null && visited.add(ancestor.name); ancestor = modules.get(ancestor.parent)) {
        // HMModel's generic runtime switches and monitor are common to every module.
        if (ancestor.name.equals("org.hortonmachine.gears.libs.modules.HMModel")) break;
        executable |= ancestor.executable;
        usage.include(ancestor.usage);
        for (var field : ancestor.ports) fields.putIfAbsent(field.direction + "." + field.name, field);
      }
      if (!executable) continue;
      String simple = module.name.substring(module.name.lastIndexOf('.') + 1);
      var review = reviewed.get(simple);
      var columns = new ArrayList<>(List.of(module.name, ports(fields, "In"), ports(fields, "Out")));
      if (review == null) columns.addAll(usage.unreviewed(fields.values()));
      else {
        if (!found.add(simple)) throw new IllegalStateException("Ambiguous module name " + simple);
        columns.add(review[1]);
        columns.addAll(Arrays.asList(review).subList(3, 8));
        String verb = review[1].substring(review[1].lastIndexOf('.') + 1).toUpperCase(Locale.ROOT);
        descriptors.add("  static final String " + verb + " = \"" + review[2] + "\";");
      }
      columns.add(review == null ? "pending" : "reviewed");
      inventory.add(String.join("\t", columns));
    }
    if (!found.equals(reviewed.keySet())) throw new IllegalStateException("Missing reviewed modules " + reviewed.keySet().stream().filter(m -> !found.contains(m)).toList());
    descriptors.add("}");
    Files.writeString(Path.of("docs/HORTONMACHINE_MODULES.tsv"), String.join("\n", inventory) + "\n");
    Files.writeString(Path.of("src/main/java/org/integratedmodelling/geospatial/library/HMDescriptors.java"),
        String.join("\n", descriptors) + "\n");
    System.out.println((inventory.size() - 1) + " module declarations, " + found.size() + " reviewed actor bindings");
  }
}
