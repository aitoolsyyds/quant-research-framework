from flow_context import InputIssue

def calculate(name,ctx,count):
 if name!='tax_pi':raise ValueError('unregisteredcomponent')
 pi=ctx.read('ebt')
 if pi<=0:raise InputIssue('SOURCE_NATIVE_EBT_NOT_POSITIVE')
 return ctx.read('taxexp')/pi
