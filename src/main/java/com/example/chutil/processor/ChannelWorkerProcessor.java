package com.example.chutil.processor;

import com.example.chutil.util.ChannelWorker;
import com.example.chutil.util.Ctx;
import java.io.IOException;
import java.io.Writer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.processing.AbstractProcessor;
import javax.annotation.processing.Filer;
import javax.annotation.processing.ProcessingEnvironment;
import javax.annotation.processing.RoundEnvironment;
import javax.annotation.processing.SupportedAnnotationTypes;
import javax.annotation.processing.SupportedSourceVersion;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.PackageElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.Elements;
import javax.lang.model.util.Types;
import javax.tools.Diagnostic;
import javax.tools.JavaFileObject;

/** 为 {@link ChannelWorker} 生成带类型检查的配套启动方法。 */
@SupportedAnnotationTypes("com.example.chutil.util.ChannelWorker")
@SupportedSourceVersion(SourceVersion.RELEASE_17)
public final class ChannelWorkerProcessor extends AbstractProcessor {
    private final Set<String> generatedOwners = new HashSet<>();
    private Elements elements;
    private Types types;

    @Override
    public synchronized void init(ProcessingEnvironment environment) {
        super.init(environment);
        elements = environment.getElementUtils();
        types = environment.getTypeUtils();
    }

    @Override
    public boolean process(
            Set<? extends TypeElement> annotations,
            RoundEnvironment roundEnvironment) {
        if (roundEnvironment.processingOver()) {
            return false;
        }

        Map<TypeElement, List<ExecutableElement>> methodsByOwner = new HashMap<>();
        for (Element element : roundEnvironment.getElementsAnnotatedWith(ChannelWorker.class)) {
            if (element.getKind() != ElementKind.METHOD) {
                continue;
            }
            ExecutableElement method = (ExecutableElement) element;
            TypeElement owner = (TypeElement) method.getEnclosingElement();
            methodsByOwner.computeIfAbsent(owner, ignored -> new ArrayList<>()).add(method);
        }

        for (Map.Entry<TypeElement, List<ExecutableElement>> entry : methodsByOwner.entrySet()) {
            TypeElement owner = entry.getKey();
            if (generatedOwners.contains(owner.getQualifiedName().toString())) {
                continue;
            }

            boolean valid = true;
            Set<String> methodNames = new HashSet<>();
            for (ExecutableElement method : entry.getValue()) {
                if (!methodNames.add(method.getSimpleName().toString())) {
                    error(method, "同一个类中的 @ChannelWorker 方法名称不能重复");
                    valid = false;
                }
                valid &= validate(method, owner);
            }
            if (valid) {
                generate(owner, entry.getValue());
            }
        }
        return true;
    }

    private boolean validate(ExecutableElement method, TypeElement owner) {
        boolean valid = true;
        if (method.getModifiers().contains(Modifier.PRIVATE)) {
            error(method, "@ChannelWorker 方法不能是 private");
            valid = false;
        }
        if (method.getModifiers().contains(Modifier.STATIC)) {
            error(method, "@ChannelWorker 方法必须是实例方法");
            valid = false;
        }
        if (!method.getTypeParameters().isEmpty() || !owner.getTypeParameters().isEmpty()) {
            error(method, "暂不支持泛型 @ChannelWorker 方法或泛型所属类");
            valid = false;
        }
        if (method.getParameters().size() != 2) {
            error(method, "方法参数必须是 (Ctx context, Job job)");
            return false;
        }

        TypeElement ctxElement = elements.getTypeElement(Ctx.class.getCanonicalName());
        TypeMirror ctxType = ctxElement.asType();
        if (!types.isSameType(method.getParameters().get(0).asType(), ctxType)) {
            error(method, "第一个参数必须是 Ctx");
            valid = false;
        }
        if (method.getParameters().get(1).asType().getKind().isPrimitive()) {
            error(method, "任务参数必须是引用类型");
            valid = false;
        }
        if (method.getReturnType().getKind() == TypeKind.VOID) {
            error(method, "@ChannelWorker 方法必须返回输出值");
            valid = false;
        }
        ChannelWorker annotation = method.getAnnotation(ChannelWorker.class);
        if (annotation != null && annotation.workers() <= 0) {
            error(method, "worker 数量必须大于 0");
            valid = false;
        }
        return valid;
    }

    private void generate(TypeElement owner, List<ExecutableElement> methods) {
        String packageName = packageName(owner);
        String generatedName = owner.getSimpleName() + "Workers";
        String qualifiedName = packageName.isEmpty()
                ? generatedName
                : packageName + "." + generatedName;
        try {
            Filer filer = processingEnv.getFiler();
            JavaFileObject source = filer.createSourceFile(qualifiedName, owner);
            try (Writer writer = source.openWriter()) {
                if (!packageName.isEmpty()) {
                    writer.write("package " + packageName + ";\n\n");
                }
                writer.write("public final class " + generatedName + " {\n");
                writer.write("    private " + generatedName + "() {}\n\n");
                for (ExecutableElement method : methods) {
                    writeStartMethod(writer, owner, method);
                }
                writer.write("}\n");
            }
            generatedOwners.add(owner.getQualifiedName().toString());
        } catch (IOException exception) {
            error(owner, "无法生成 " + qualifiedName + "：" + exception.getMessage());
        }
    }

    private void writeStartMethod(Writer writer, TypeElement owner, ExecutableElement method)
            throws IOException {
        ChannelWorker annotation = method.getAnnotation(ChannelWorker.class);
        String methodName = method.getSimpleName().toString();
        String startName = "start" + Character.toUpperCase(methodName.charAt(0))
                + methodName.substring(1);
        String ownerType = owner.getQualifiedName().toString();
        String jobType = method.getParameters().get(1).asType().toString();
        String resultType = method.getReturnType().toString();

        writer.write("    public static com.example.chutil.util.WorkerHandle ");
        writer.write(startName);
        writer.write("(");
        writer.write(ownerType);
        writer.write(" target, com.example.chutil.util.Ctx context, ");
        writer.write("com.example.chutil.util.Channel<");
        writer.write(jobType);
        writer.write("> input, com.example.chutil.util.Channel<");
        writer.write(resultType);
        writer.write("> output) {\n");
        writer.write("        return com.example.chutil.util.Workers.start(\n");
        writer.write("                context, input, output, ");
        writer.write(Integer.toString(annotation.workers()));
        writer.write(",\n");
        writer.write("                (workerContext, job) -> target.");
        writer.write(methodName);
        writer.write("(workerContext, job));\n");
        writer.write("    }\n\n");
    }

    private String packageName(TypeElement owner) {
        PackageElement packageElement = elements.getPackageOf(owner);
        return packageElement.isUnnamed()
                ? ""
                : packageElement.getQualifiedName().toString();
    }

    private void error(Element element, String message) {
        processingEnv.getMessager().printMessage(Diagnostic.Kind.ERROR, message, element);
    }
}
